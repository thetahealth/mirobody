"""Surface algebra for indicator names: NFKC-lite folding + a CJK-aware tokenizer.

Pure Python, no dependencies, no data files: importable anywhere in the engine.

**Two normalizers live here, and the split is load-bearing.**
:func:`index_fold` is the BUNDLE's normalizer: the keys in ``alias_keys.bin``
were folded with it at build time, so changing it would silently stop those
keys matching. It is therefore frozen by the artifact, and it is minimal:
NFKC + casefold, and nothing else. :func:`normalize` is the LOOKUP side, free
to be as thorough as the input deserves; it derives *additional* candidate
surfaces that are then looked up with :func:`index_fold`.

One function that the build and the runtime must agree on exactly has one
home, and it is on the runtime side, because the build tooling does not ship:
``standardize_build/build_bundle.py`` imports :func:`index_fold` from here.

What that thoroughness buys, measured on real report text:

* ``ＦＢＧ`` (full-width), ``LDL–C`` (en-dash), ``mg/m²`` (superscript),
  ``空腹　血糖`` (ideographic space) all fold to the plain form. Before this,
  ``LDL–C`` missed while ``LDL-C`` resolved: one invisible codepoint apart.
* ``fasting_glucose`` tokenizes to ``fasting glucose``. Every ``POST /data``
  example in the platform docs names indicators in snake_case, and every one of
  them missed while its spaced form resolved.

A run of CJK is deliberately ONE token: it keeps ``血糖`` and ``空腹血糖``
distinct surfaces rather than making one a substring of the other.

The folds are deliberately conservative, and they are pinned rather than tuned:
``test_lexical.py`` golden-locks every one of them, because a fold that looks
harmless in isolation changes which surface a term collides with.
"""

from __future__ import annotations

import re
import unicodedata
from typing import NamedTuple

__all__ = [
    "SIDE_BOTH",
    "SIDE_LEFT",
    "SIDE_RIGHT",
    "SPECIMEN_SYSTEMS",
    "Side",
    "TRAILING_PARENTHETICAL",
    "Timing",
    "antibody_class",
    "fold_ocr_immunoglobulin",
    "fold_plural",
    "fold_script_boundary",
    "heading_side",
    "hpv_genotype",
    "index_fold",
    "is_component_suffix",
    "join_cjk_spaces",
    "join_series_suffix",
    "latin_greek_head",
    "measure_stems",
    "measure_synonyms",
    "normalize",
    "printed_side",
    "says_antibody",
    "says_testing",
    "split_camel",
    "split_specimen_prefix",
    "split_timing",
    "split_trailing_hyphen",
    "split_trailing_latin",
    "split_trailing_parenthetical",
    "split_trailing_space_acronym",
    "strip_report_marks",
    "surface_variants",
    "word_tokens",
]

# NFKC-lite: the 1:1 codepoint folds that actually occur in clinical surfaces.
_SUPERSCRIPT = {
    "⁰": "0", "¹": "1", "²": "2", "³": "3", "⁴": "4",
    "⁵": "5", "⁶": "6", "⁷": "7", "⁸": "8", "⁹": "9",
}

# Hyphen / dash / minus variants → ASCII "-". IUPAC chemical names use U+2010,
# and a report exported from Word carries en-dashes; both look identical on
# screen to the ASCII form the index was built with.
_DASHES = {"‐", "‑", "‒", "–", "—", "―", "−", "⁃"}

_ASCII_WS = frozenset(" \t\n\r\f\v")

# A trailing parenthetical, in any of the bracket pairs a lab report uses.
# Full-width（）is what a Chinese report prints; 【】appears in some templates.
TRAILING_PARENTHETICAL = re.compile(r"[（(\[【]([^)）\]】]*)[)）\]】]\s*$")


def index_fold(s: str) -> str:
    """NFKC normalize + casefold. CJK passes through unchanged.

    **The bundle's own key fold: do not "improve" it.** Every key in
    ``alias_keys.bin`` was written through this exact function, so any change
    here stops those keys matching and the resolver silently loses recall. The
    build pass that mints the index (``standardize_build/build_bundle.py``)
    imports it from here rather than keeping a second copy, which is what makes
    "the build and the runtime fold identically" a fact instead of a convention.

    ``casefold`` (not ``lower``) handles ß correctly; CJK is unaffected. It does
    not round-trip Turkish: `İ` folds to `i` plus a combining dot above and `I`
    to `i` where Turkish reads `ı`. That gap is closed on the query side by
    :func:`turkish_i_variants`, never here, because every key in
    ``alias_keys.bin`` came out of this function and a change would lose the
    keys it has rather than gain the ones it lacks.
    """
    if not s:
        return ""
    return unicodedata.normalize("NFKC", s).strip().casefold()


def _fold_cp(ch: str) -> str:
    if ch in _SUPERSCRIPT:
        return _SUPERSCRIPT[ch]
    if ch == "　":  # ideographic space
        return " "
    if ch in _DASHES:
        return "-"
    o = ord(ch)
    if 0xFF01 <= o <= 0xFF5E:  # full-width ASCII
        return chr(o - 0xFEE0)
    return ch


def normalize(text: str) -> str:
    """NFKC-lite fold + ASCII casefold + whitespace collapse/trim.

    ASCII ``A-Z`` only, not a full Unicode casefold: CJK and Greek pass through
    untouched, which is what keeps ``β2-微球蛋白`` intact.
    """
    out: list[str] = []
    pending_space = False
    wrote_any = False
    for raw in text or "":
        ch = _fold_cp(raw)
        if ch in _ASCII_WS:
            if wrote_any:
                pending_space = True
            continue
        if "A" <= ch <= "Z":
            ch = ch.lower()
        if pending_space:
            out.append(" ")
            pending_space = False
        out.append(ch)
        wrote_any = True
    return "".join(out)


def _is_ascii_alnum(ch: str) -> bool:
    return ("a" <= ch <= "z") or ("0" <= ch <= "9")


def word_tokens(text: str) -> list[str]:
    """Split ``normalize(text)`` into word tokens.

    A token is a maximal run of ASCII ``[a-z0-9]`` **or** a maximal run of
    non-ASCII codepoints. Every ASCII non-alphanumeric byte (space, slash,
    bracket, comma, and crucially ``_`` and ``-``) is a separator. No stopword
    or number filtering: the matcher needs ``hpv 16`` and ``vitamin d``.
    """
    out: list[str] = []
    cur: list[str] = []
    cur_nonascii = False
    for ch in normalize(text):
        if _is_ascii_alnum(ch):
            if cur and cur_nonascii:
                out.append("".join(cur))
                cur = []
            cur.append(ch)
            cur_nonascii = False
        elif ord(ch) >= 0x80:
            if cur and not cur_nonascii:
                out.append("".join(cur))
                cur = []
            cur.append(ch)
            cur_nonascii = True
        else:
            if cur:
                out.append("".join(cur))
                cur = []
    if cur:
        out.append("".join(cur))
    return out


def fold_plural(token: str) -> str:
    """An English word token with its plural ending folded off, for MATCHING.

    ``triglycerides`` and ``triglyceride`` are one word to a reader, and a
    token comparison treated them as two: on the 1.5.4 local-model evaluation
    the keyword ``triglycerides`` found nothing in a catalogue whose reading
    was labelled ``Triglyceride [Moles/volume] in Serum or Plasma``, while
    ``triglyceride`` found it. A model writes the plural as often as not, and
    device metric names are plural (``heartRates``, ``systolicPressures``).

    A matching key, not a lemma: both sides of a comparison go through it, so
    ``calories`` and ``calorie`` need only land on the SAME string (``calory``),
    not on the dictionary form. The rules are the regular English ones, by
    suffix, never a word list: ``-ies`` and ``-ie`` to ``-y``, ``-sses`` to
    ``-ss``, and a final ``-s`` dropped unless the word ends ``-ss``, ``-us`` or
    ``-is`` (``mass``, ``status``, ``analysis`` are singular). Tokens under four
    letters are left alone, which keeps ``gas``, ``abs`` and ``hrs`` apart from
    ``ga``, ``ab`` and ``hr``; anything that is not plain ASCII letters
    (``hba1c``, ``25``, CJK) passes through unchanged.
    """
    t = token or ""
    if len(t) < 4 or not (t.isascii() and t.isalpha()):
        return t
    if t.endswith("ies") and len(t) > 4:
        t = t[:-3] + "y"
    elif t.endswith("sses"):
        t = t[:-2]
    elif t.endswith("s") and not t.endswith(("ss", "us", "is")):
        t = t[:-1]
    if t.endswith("ie"):
        t = t[:-2] + "y"
    return t


# A hyphen or plain space directly between a Latin/digit run and a run of
# CJK ideographs or kana, in either order: `LDL-コレステロール` and `LDL
# コレステロール` both print the fused `LDLコレステロール` that
# resolver_overrides.tsv carries, with a separator the corpus key never had
# (#F011). `25-OH维生素D` is untouched: its hyphen sits between two ASCII
# runs, not at a script boundary.
_LATIN_RUN = r"[A-Za-z0-9]"
_CJK_KANA_RUN = r"[\u3400-\u9fff豈-﫿぀-ヿ]"
_SCRIPT_BOUNDARY_SEPARATOR = re.compile(
    rf"(?<={_LATIN_RUN})[ \t-]+(?={_CJK_KANA_RUN})"
    rf"|(?<={_CJK_KANA_RUN})[ \t-]+(?={_LATIN_RUN})"
)


def fold_script_boundary(term: str) -> str:
    """``term`` with a hyphen/space removed at a Latin<->CJK/kana boundary;
    unchanged when there is no such boundary."""
    return _SCRIPT_BOUNDARY_SEPARATOR.sub("", term or "")


# "Total Cholesterol-TC" -> "Total Cholesterol", "TC": the analyte and its
# abbreviation hyphen-joined, which is what `mirobody parse` emits. On the
# shipped demo report 12 of 12 extracted names had this shape and 0 resolved;
# `split_trailing_space_acronym` below handles the space-separated form.
# Bounded both sides so it splits off a suffix and not a word:
# three characters minimum before the hyphen, seven maximum after, tail
# starting alphanumeric. "High-Density Lipoprotein" and "25-Hydroxyvitamin D3"
# are untouched.
_TRAILING_HYPHEN_ABBREV = re.compile(r"(?<=\w{3})-([A-Za-z][A-Za-z0-9]{0,6}|[0-9][A-Za-z0-9]{0,6})$")

# A tail that names a FRACTION of the parent analyte, not a spelling of it:
# the CK isoenzymes, the five LDH isoenzymes, bone-specific ALP, and any
# bare number (HPV-16, IgG-4, apolipoprotein A-1). Stripping one of these
# answers the parent's code for the child, confidently and wrong:
# `Creatine Kinase-MB 25 U/L` came back as total CK.
_COMPONENT_SUFFIX = re.compile(r"^(?:MB|BB|MM|LDH?[1-5]|BALP|B-ALP|[0-9]+)$", re.I)


def is_component_suffix(token: str) -> bool:
    """Whether a trailing token is a component of the analyte before it."""
    return bool(_COMPONENT_SUFFIX.match((token or "").strip()))


def split_trailing_hyphen(term: str) -> tuple[str, str]:
    """``"Total Cholesterol-TC"`` → ``("Total Cholesterol", "TC")``; ``("", "")``
    when there is no hyphenated tail. Pure syntax: whether `TC` is safe to
    read as an abbreviation of the stem (a component suffix like `-MB` is
    not) is for the caller's agreement check, not this split -- see
    `OfflineResolver.resolve` for why the two are kept apart (#305)."""
    m = _TRAILING_HYPHEN_ABBREV.search(term or "")
    if not m:
        return "", ""
    return term[: m.start()].strip(), m.group(1)


# "Vitamin D-3", "Complement C-3": a single letter, a hyphen, a number. The
# index spells these joined (D3, C3, B12); left apart, the tail fell to the
# trailing-token rule and `Vitamin` alone answered. Two-letter stems such as
# CA-125 and IgG-4 are index keys already and are left alone.
_SERIES_SUFFIX = re.compile(r"(?<![A-Za-z0-9])([A-Za-z])-(\d{1,3})$")


def join_series_suffix(term: str) -> str:
    """``"Vitamin D-3"`` to ``"Vitamin D3"``; unchanged when there is no such tail."""
    return _SERIES_SUFFIX.sub(r"\1\2", term or "")


# "TotalCholesterol", "HemoglobinA1c": a LIS export or an OCR pass drops the
# spaces, and the folded key `totalcholesterol` matches nothing. Split only
# after two lowercase letters, so `eGFR`, `HbA1c`, `IgG` and `pH` stay whole.
_CAMEL_BOUNDARY = re.compile(r"(?<=[a-z]{2})(?=[A-Z])")


def split_camel(term: str) -> str:
    """``"TotalCholesterol"`` to ``"Total Cholesterol"``; unchanged otherwise."""
    return _CAMEL_BOUNDARY.sub(" ", term or "")


# "Fasting plasma glucose FPG" -> "Fasting plasma glucose", "FPG": the
# analyte and its abbreviation space-joined, the shape `split_camel` also
# produces from "FastingPlasmaGlucoseFPG". Needs whitespace before the
# token, unlike the hyphen shape above.
_TRAILING_SPACE_ACRONYM = re.compile(r"\s+([A-Z][A-Z0-9-]{1,7})$")


def split_trailing_space_acronym(term: str) -> tuple[str, str]:
    """``"Fasting plasma glucose FPG"`` → ``("Fasting plasma glucose", "FPG")``;
    ``("", "")`` when there is no such tail. Case-sensitive on purpose: this
    is a case test (an ALL-CAPS trailing word), and the caller must pass the
    term as printed, not `normalize`d, or every trailing word would match."""
    m = _TRAILING_SPACE_ACRONYM.search(term or "")
    if not m:
        return "", ""
    return term[: m.start()].strip(), m.group(1)


# A CJK run followed directly by Latin letters, with no bracket and no space
# between them: `白细胞WBC`, `胆固醇HDL-C`, `糖化血红蛋白HbA1c`. The lookbehind
# requires at least one CJK codepoint right before the match, so a term that
# is already all-Latin (`HDL-C` on its own) never matches, and the match
# starts on a LETTER so a trailing bare number is not read as an abbreviation.
# A Greek letter counts: `β2-微球蛋白β2-MG` is the stem and `β2-MG`, and
# without it the hyphen shape split `β2-微球蛋白β2` from `MG`, which answered
# magnesium.
_TRAILING_LATIN = re.compile(r"(?<=[\u3400-\u9fff豈-﫿])([A-Za-zΑ-Ωα-ω][A-Za-z0-9Α-Ωα-ω-]*)$")


def split_trailing_latin(term: str) -> tuple[str, str]:
    """``"白细胞WBC"`` → ``("白细胞", "WBC")``; ``("", "")`` when there is none.

    The glued shape of a name and its abbreviation (#305): the same report
    that writes `血红蛋白(HGB)` or `血红蛋白 HGB` writes `血红蛋白HGB` just as
    often, with the script change standing in for the bracket or the space.
    """
    match = _TRAILING_LATIN.search(term or "")
    if not match:
        return "", ""
    inside = match.group(1)
    stem = term[: match.start()].strip()
    return (stem, inside) if stem else ("", "")


#: Turkish writes two i's that Unicode casefolding does not round-trip: `İ`
#: casefolds to `i` plus a combining dot above, and `I` casefolds to `i` where
#: Turkish reads `ı`. An all-caps report therefore folds to a key no Turkish row
#: ever produced. Measured: `TRİGLİSERİT` to `tri̇gli̇seri̇t`, which matched
#: nothing, and `GLUKOZ (AÇLIK)` to `glukoz (açlik)` against a stored
#: `glukoz (açlık)`, so it fell back to plain glucose and dropped "fasting".
_TR_READ_AS_TURKISH = str.maketrans({"İ": "i", "I": "ı"})
_TR_READ_AS_ASCII = str.maketrans({"ı": "i"})


def turkish_i_variants(term: str) -> list[str]:
    """``term`` with its Turkish i's read the other way; empty when it has none.

    Both directions, because either spelling may be the one that was printed:
    `İ`/`I` as the Turkish lowercase `i`/`ı`, and `ı` as the ASCII `i` a
    non-Turkish writer types. Callers append these after the term as written,
    so they can only turn a miss into a hit.
    """
    out: list[str] = []
    for candidate in (term.translate(_TR_READ_AS_TURKISH), term.translate(_TR_READ_AS_ASCII)):
        if candidate and candidate != term and candidate not in out:
            out.append(candidate)
    return out


# A space between two Chinese characters is never part of a name: Chinese
# writes words without spaces, so one inside `游离甲状 腺素` or `乙肝病毒表面
# 抗原` is where a table cell wrapped or OCR broke a line. Of 3,972 distinct
# lines in MedRepBench's Chinese lab reports, 57 missed for this alone.
_CJK_GAP = re.compile(r"(?<=[\u3400-\u9fff])\s+(?=[\u3400-\u9fff])")

# A Latin letter typed where the Greek one belongs, at the head of a Chinese
# name: `a-淀粉酶` for α-淀粉酶, `r-谷氨酰基转移酶` for γ-. Lower case only and
# only before a Chinese character, so a group letter (`A群链球菌`) and an
# English abbreviation are never read as Greek.
_LATIN_FOR_GREEK = {"a": "α", "b": "β", "r": "γ", "y": "γ"}
_LATIN_GREEK_HEAD = re.compile(r"^([abry])\s*[-－]?\s*(?=[\u3400-\u9fff])")


def join_cjk_spaces(term: str) -> str:
    """``term`` with the spaces between Chinese characters removed."""
    return _CJK_GAP.sub("", term or "")


def latin_greek_head(term: str) -> str:
    """``term`` with a leading Latin a/b/r/y read as α/β/γ; ``""`` when the
    name does not start that way."""
    m = _LATIN_GREEK_HEAD.match(term or "")
    if not m:
        return ""
    return f"{_LATIN_FOR_GREEK[m.group(1)]}-{term[m.end():]}"


def surface_variants(term: str) -> list[str]:
    """The spellings of ``term`` worth trying, most faithful first.

    Never more than eleven, and the first is always the term as written, so a
    caller that stops at the first hit keeps today's answer for today's inputs.
    Every entry after the first can only turn a miss into a hit.

    Every entry changes how the name is WRITTEN and never what it says: a
    space, a script, a case, a joint. A word that carries meaning (a specimen,
    a time, a measure word) is not dropped here; `measure_stems`,
    `split_timing` and `split_specimen_prefix` each handle one kind, and the
    resolver checks what the word said against the code it lands on.

    One of them is the zh-Hant → zh-Hans fold. The index's Chinese keys come
    from LOINC's zh-CN variant and the hand-curated rows in
    ``res/loinc/resolver_overrides.tsv`` are Simplified too, so a Traditional
    spelling found little: measured when the fold was added, of eight common
    indicators whose Traditional spelling differs, two resolved and six
    returned nothing. See :mod:`mirobody.kernel.zh_fold` for why folding is a script
    transform and never a translation.
    """
    from .zh_fold import fold_to_hans

    out: list[str] = []
    joined = join_cjk_spaces(term)
    candidates = (
        term,
        normalize(term),
        joined,
        " ".join(word_tokens(term)),
        join_series_suffix(term),
        fold_to_hans(joined),
        split_camel(term),
        fold_script_boundary(term),
        latin_greek_head(joined),
        *turkish_i_variants(term or ""),
    )
    for candidate in candidates:
        candidate = (candidate or "").strip()
        if candidate and candidate not in out:
            out.append(candidate)
    return out


# The analyte followed by the word for HOW it was counted: "monocyte count",
# "neutrophil percentage", "中性粒细胞计数", "白细胞总数", or led by the specimen
# a serum test is drawn from. The index knows the analyte, and the unit then
# decides between its count and its fraction code, so the measure word only
# stands between the report and a hit. On migrated production rows fourteen
# distinct CBC names were unresolved for this reason alone.
_MEASURE_PREFIX = re.compile(r"^(?:serum|plasma|absolute)\s+", re.I)
_MEASURE_SUFFIX = re.compile(r"\s+(?:absolute\s+)?(?:counts?|percentages?|percent|number|abs\.?)\s*$", re.I)
_MEASURE_SUFFIX_CJK = (
    "百分比", "百分数", "百分數", "绝对数", "絕對數", "绝对值", "絕對值",
    "计数", "計數", "总数", "總數", "个数", "個數", "数目", "數目", "数", "數",
)

# Measure words that say the reading is a FRACTION, spelled another way than
# the `百分比` the index knows. `中性粒细胞比率` and `淋巴细胞比率` are how
# hospital CBC analysers print the differential, and `百分比` already answers
# the fraction code; stripping the word instead would leave a name with no unit
# on the count code. `比率`/`比例` only after `细胞`: `凝血酶原时间比率` and
# `大型血小板比率` are other measurements, not a percentage of a cell type.
_FRACTION_SPELLINGS = (
    (re.compile(r"(细胞|細胞)(?:比率|比例)$"), r"\1百分比"),
    (re.compile(r"百分率$"), "百分比"),
)


def measure_synonyms(term: str) -> list[str]:
    """``term`` with a fraction measure word respelled as ``百分比``; empty when
    it has none. Spaces between Chinese characters are joined first, so the
    word is found where a line wrapped inside it."""
    text = join_cjk_spaces((term or "").strip())
    out: list[str] = []
    for pattern, spelling in _FRACTION_SPELLINGS:
        respelled = pattern.sub(spelling, text)
        if respelled != text and respelled not in out:
            out.append(respelled)
    return out


# The side of the body a printed name or section heading states, in the words
# LOINC's SYSTEM axis uses for it (`Eye.right`, `Kidney.left`,
# `Eye.bilateral`). An eye, ear, limb or breast is measured on each side under
# one name, and the side decides which reading it is: an eye report prints
# `Comp. AL` for both eyes and puts OD and OS in the column heading (#449).
SIDE_RIGHT = "right"
SIDE_LEFT = "left"
SIDE_BOTH = "bilateral"

_CJK_SIDE = {"右": SIDE_RIGHT, "左": SIDE_LEFT, "双": SIDE_BOTH, "雙": SIDE_BOTH, "両": SIDE_BOTH}
# What a bare 左/右 is followed by when it names a side rather than starting a
# word of its own: 左旋/右旋 (levo-/dextro-), 左甲状腺素, 右美沙芬 and 左氧氟沙星
# begin drug names a drug-level report prints.
_CJK_BODY = "眼耳侧側肾腎乳上下手足臂腿膝髋髖肩肘腕踝肺心颈頸股胫脛桡橈尺叶葉卵睾冠锁鎖"
# A side marker that names nothing but the side: 右眼眼压 keeps 眼压, 右肾长径 keeps 肾长径.
_CJK_MARKER = "眼耳侧側"
_DELIMIT = r"\s()（）\[\]【】|/,，;；:：\-"
_SIDE_PATTERNS: tuple[tuple[re.Pattern[str], str | None], ...] = (
    (re.compile(rf"左右(?=[{_CJK_BODY}])"), SIDE_BOTH),
    (re.compile(rf"[（(]\s*([右左双雙両])\s*[{_CJK_MARKER}]?\s*[)）]"), None),
    (re.compile(rf"([右左双雙両])(?=[{_CJK_BODY}])"), None),
    (re.compile(rf"(?:^|(?<=[{_DELIMIT}]))([右左双雙両])(?=$|[{_DELIMIT}])"), None),
    # Not the second half of 左右, which closes a phrase as "about" (`血糖5.6左右`,
    # `病程10天左右`): read as a side, it split an unsided reading's series.
    (re.compile(rf"(?<=[㐀-鿿A-Za-z0-9{_DELIMIT}])(?<![左右])[{_DELIMIT}]*([右左])\s*$"), None),
    # Oculus dexter, sinister, uterque: only a token of its own, so `OD值`
    # (an assay's optical density) is not an eye.
    (re.compile(rf"(?:^|(?<=[{_DELIMIT}]))(OD|OS|OU)(?=$|[{_DELIMIT}])"), None),
    (re.compile(rf"(?:^|(?<=[{_DELIMIT}]))(Rt|Lt)\.?(?=$|[{_DELIMIT}])"), None),
    (re.compile(r"\b(right|left)\b(?:\s+(?:eye|ear|side))?", re.I), None),
    (re.compile(r"\b(?:bilateral|both\s+(?:eyes|ears|sides))\b", re.I), SIDE_BOTH),
    (re.compile(r"(?<![а-яё])(прав|лев)(?:ый|ая|ое|ого|ой|ом|ые|ых)(?![а-яё])(?:\s+глаз[а-яё]*)?", re.I), None),
    (re.compile(r"(?<![а-яё])об(?:а|оих)\s+глаз[а-яё]*", re.I), SIDE_BOTH),
)
_SIDE_WORD = {"右": SIDE_RIGHT, "左": SIDE_LEFT, "OD": SIDE_RIGHT, "OS": SIDE_LEFT, "OU": SIDE_BOTH,
              "RT": SIDE_RIGHT, "LT": SIDE_LEFT, "RIGHT": SIDE_RIGHT, "LEFT": SIDE_LEFT,
              "ПРАВ": SIDE_RIGHT, "ЛЕВ": SIDE_LEFT, **_CJK_SIDE}


class Side(NamedTuple):
    """`side` is `SIDE_RIGHT`, `SIDE_LEFT`, `SIDE_BOTH` or ""; `rest` is the
    text with the words that stated it taken out."""

    side: str
    rest: str


def printed_side(text: str) -> Side:
    """The one side `text` states, and `text` less the words that state it.

    ``"右眼眼压"`` → ``Side("right", "眼压")``; ``"眼压(左)"`` → ``("left",
    "眼压")``; ``"IOP OD"`` → ``("right", "IOP")``; ``"轴长值 OS | 左"`` →
    ``("left", "轴长值")``. Two sides (``"OD/OS"``, ``"右 左"``) or none answer
    ``Side("", text)``: a heading over both columns says nothing about either.

    Narrow on purpose. A side is never inferred from anatomy (`LV EF` is the
    left ventricle by convention, not by a word on the page), a single letter
    is never a side (`FVC(L)` is litres), and a side glued to a word of
    another script is not read (`OD值` is optical density).
    """
    text = text or ""
    found = _side_spans(text)
    if len({side for _, _, side in found}) != 1:
        return Side("", text)
    rest = text
    for start, end, _ in sorted(found, reverse=True):
        before, after = rest[:start], rest[end:]
        # 右眼眼压 and 乳腺左侧 drop the marker with the side; 右眼压 keeps it,
        # because 眼压 is the word and 压 alone is not.
        if after[:1] and after[0] in _CJK_MARKER and len(after[1:].strip()) != 1 and rest[start] in _CJK_SIDE:
            after = after[1:]
        rest = before + " " + after
    rest = re.sub(rf"(^[{_DELIMIT}]+|[{_DELIMIT}]+$)", "", re.sub(r"\s+", " ", rest)).strip()
    rest = re.sub(r"[（(]\s*[)）]", "", rest).strip()
    return Side(found[0][2], _rebalanced(rest, text))


#: A bracket's two ends, each width either way round: `（AL)` is printed.
_BRACKETS = (("(（", ")）"), ("[【", "]】"))


def _rebalanced(rest: str, text: str) -> str:
    """`rest` with the bracket its edges cut off given back, when `text`
    closed it. The edges are delimiters, and a bracket is one: `Axial
    length (AL) OD` left `Axial length (AL`, which no name is, and was
    asked about where `Axial length (AL)` under an OD heading was coded."""
    for opens, closes in _BRACKETS:
        unclosed = sum(rest.count(c) for c in opens) - sum(rest.count(c) for c in closes)
        if unclosed > 0 and sum(text.count(c) for c in closes) >= sum(text.count(c) for c in opens):
            # The width the name opened with: `（AL` closes with `）`.
            last = max(rest.rfind(c) for c in opens)
            rest += closes[opens.index(rest[last])] * unclosed
        elif unclosed < 0 and sum(text.count(c) for c in opens) >= sum(text.count(c) for c in closes):
            first = min(i for i in (rest.find(c) for c in closes) if i >= 0)
            rest = opens[closes.index(rest[first])] * -unclosed + rest
    return rest


def _side_spans(text: str) -> list[tuple[int, int, str]]:
    """Where `text` states a side: (start, end, side) per word, first
    pattern first, none overlapping."""
    found: list[tuple[int, int, str]] = []
    for pattern, fixed in _SIDE_PATTERNS:
        for m in pattern.finditer(text):
            if any(m.start() < end and start < m.end() for start, end, _ in found):
                continue
            word = m.group(1) if m.groups() and m.group(1) else m.group(0)
            side = fixed or _SIDE_WORD.get(word.upper()) or _SIDE_WORD.get(word[:4].upper(), "")
            if side:
                found.append((m.start(), m.end(), side))
    return found


def heading_side(name: str, heading: str) -> str:
    """The side a section heading lends a reading whose name states none:
    an eye report prints `Comp. AL` in both columns and OD or OS above each
    (#449). "" when the name states its own side or the heading states none.
    A device reading has no heading; reading its name for a side anyway was
    about 39% of `prepare` and `coding_for` on 5,000 heart-rate readings.

    Both sides fused to one organ inside a longer heading (`双肾` in
    `体检肝胆胰脾双肾彩超检查`) is an exam's scope, not a column: it reaches
    only a name of that organ (`肾脏`), never the liver beside it. One side
    on an organ (`左肾` over `长径`) is a section by side and reaches all."""
    if not heading:
        return ""
    if printed_side(name).side:
        return ""
    spans = _side_spans(heading)
    sides = {side for _, _, side in spans}
    if len(sides) != 1:
        return ""
    side = sides.pop()
    if side == SIDE_BOTH and not any(_both_reach(heading, start, end, name) for start, end, _ in spans):
        return ""
    return side


#: Of `_CJK_MARKER`, the words that are the organ: `双眼` is both eyes, where
#: `双侧` is "both sides of" the organ after it.
_CJK_WHOLE_ORGAN = "眼耳"


def _both_reach(heading: str, start: int, end: int, name: str) -> bool:
    """Whether the both-sides word at `heading[start:end]` reaches `name`.
    A word of its own (`OU`, `（双侧）`) or both eyes or ears (`双眼`,
    `双眼生物测量`: an eye exam's `K1` and `Comp. AL` name no eye) reaches
    every reading; one fused to another organ (`双肾`, `双侧甲状腺`) reaches
    the name that organ is in. `双眼角膜曲率值` read its `眼` as the `侧` of
    `双侧`, looked for `角` in `K1` and lent no side, so a one-eye alias
    coded a reading of both eyes."""
    organ = heading[end:end + 1]
    if heading[start:end] not in ("左右", "双", "雙", "両") or not organ or organ not in _CJK_BODY:
        return True
    if organ in _CJK_WHOLE_ORGAN:
        return True
    if organ in _CJK_MARKER:
        organ = heading[end + 1:end + 2]
        if not organ or re.match(rf"[{_DELIMIT}]", organ):
            return True
    return organ in name


# A specimen word printed before the analyte: `血清促甲状腺激素`, `尿肌酐`,
# `serum glucose`. The word is part of what was measured, so it is never just
# dropped: the resolver answers the analyte, then keeps the answer only in a
# code for this specimen, switching to the analyte's sibling in it when the
# analyte's own answer is another specimen. `serum glucose` answered 2339-0,
# glucose in blood, before that check.
SPECIMEN_SYSTEMS: dict[str, frozenset[str]] = {
    "serum": frozenset({"Ser/Plas", "Ser"}),
    # A coagulation test is drawn into platelet-poor plasma (`PPP`): the
    # plasma of `血浆凝血酶原时间` is that specimen.
    "plasma": frozenset({"Ser/Plas", "Plas", "PPP"}),
    "blood": frozenset({"Bld"}),
    "urine": frozenset({"Urine"}),
}
_SPECIMEN_WORDS: tuple[tuple[str, str], ...] = (
    ("血清", "serum"), ("血浆", "plasma"), ("血漿", "plasma"),
    ("全血", "blood"),
    ("尿液", "urine"), ("尿", "urine"),
)
_SPECIMEN_WORDS_LATIN = re.compile(r"^(serum|plasma)\s+", re.I)
_SPECIMEN_SUFFIX = re.compile(r",\s*(serum|plasma|blood)$", re.I)
# Only try the start of each whitespace run so a near miss is linear.
_MEASURE_ENDING = re.compile(r"(?<!\s)\s+(level|concentration)$", re.I)
# Words that START with the character for urine and are not urine's anything:
# urate, urea and urea nitrogen, urobilinogen, uracil, urokinase, uridine,
# allantoin, uroporphyrin. `尿酸(UA)` split here answered urate in URINE.
_URINE_WORDS = ("酸", "素", "胆原", "嘧啶", "激酶", "苷", "囊素", "卟啉")
_CJK_HEAD = re.compile(r"^[\u3400-\u9fff]+")


def split_specimen_prefix(term: str) -> tuple[str, str] | None:
    """``(kind, stem)`` when ``term`` starts with a specimen word, where
    ``kind`` keys :data:`SPECIMEN_SYSTEMS`; ``None`` otherwise.

    After the one-character `尿`, the stem must start with two Chinese
    characters and not with a word in `_URINE_WORDS`: `尿酸` is urate and
    `尿素` urea, not urine's acid."""
    text = join_cjk_spaces((term or "").strip())
    m = _SPECIMEN_WORDS_LATIN.match(text)
    if m:
        stem = text[m.end():].strip()
        return (m.group(1).casefold(), stem) if len(stem) >= 2 else None
    for word, kind in _SPECIMEN_WORDS:
        if not text.startswith(word):
            continue
        stem = text[len(word):].strip(" -_:：")
        if len(stem) < 2:
            return None
        if word == "尿":
            head = _CJK_HEAD.match(stem)
            if not head or len(head.group(0)) < 2 or stem.startswith(_URINE_WORDS):
                return None
        return kind, stem
    return None


def split_specimen_suffix(term: str) -> tuple[str, str] | None:
    """``(kind, stem)`` for a comma-separated specimen, as in `Creatinine, Serum`."""
    text = term.strip()
    match = _SPECIMEN_SUFFIX.search(text)
    if match and (stem := text[:match.start()].rstrip()):
        return match.group(1).casefold(), stem
    return None


def split_measure_ending(term: str) -> tuple[str, str] | None:
    """``(stem, ending)`` for a terminal `level` or `concentration`."""
    text = term.strip()
    match = _MEASURE_ENDING.search(text)
    if match:
        return text[:match.start()], match.group(1).lower()
    return None


def measure_stems(term: str) -> list[str]:
    """``term`` without its measure words, longer stem first; empty when there
    is nothing to strip. A bare ``数`` is only taken off a stem of two or more
    characters, so ``指数`` and ``系数`` are never cut into a word."""
    text = (term or "").strip()
    out: list[str] = []

    def add(stem: str) -> None:
        stem = stem.strip(" -_:：")
        if stem and stem != text and stem not in out:
            out.append(stem)

    stripped = _MEASURE_PREFIX.sub("", text)
    add(stripped)
    add(_MEASURE_SUFFIX.sub("", stripped))
    for suffix in _MEASURE_SUFFIX_CJK:
        if stripped.endswith(suffix) and len(stripped) - len(suffix) >= 2:
            add(stripped[: -len(suffix)])
            break
    return out


# What a checkup report prints AFTER a name and is not part of it: the word for
# the assay (`尿酸(UA)测定`, `低密度脂蛋白胆固醇测定`) and a flag mark
# (`γ-谷氨酰基转移酶*`). Every `名称(缩写)测定` name on a self-hosted 1.5.10's
# reports went uncoded while the bare name resolved (#234). `检测` is stripped
# too, but it is the general word for testing and a heading takes it as often
# as an analyte does (`心血管检测`, `实验室检测`): `OfflineResolver.resolve`
# answers one only when the name it leaves corroborates itself. `定性` and
# `定量` are NOT here: they say which test it is, not that it is one.
_FLAG_MARKS = frozenset("*＊↑↓")
_TESTING_WORDS = ("检测", "檢測")
_ASSAY_WORDS = ("测定", "測定", *_TESTING_WORDS)

# What a report prints BEFORE a name: a mark for an accredited or abnormal
# item (`★凝血酶时间`, `*癌胚抗原`, `☆粪便隐血试验`), and a row number with its
# separator (`24.血小板压积`, `3★甲状腺素`). A number with no separator is
# left alone: `25羟维生素D` and `17-羟孕酮` start with one.
_LEADING_MARKS = re.compile(r"^(?:\d{1,2}\s*)?[★☆*＊※#]+\s*|^\d{1,2}\s*[.．、)）]\s*(?=[\u3400-\u9fff])")


def says_testing(term: str) -> bool:
    """True when ``term`` ends in ``检测`` (before any flag mark)."""
    text = (term or "").rstrip()
    end = len(text)
    while end and (text[end - 1].isspace() or text[end - 1] in _FLAG_MARKS):
        end -= 1
    return text.endswith(_TESTING_WORDS, 0, end)


def strip_report_marks(term: str) -> str:
    """``term`` without a leading mark or row number, or a trailing
    ``测定``/``检测`` or flag mark; ``""`` when there is none, or when nothing
    would be left of the name."""
    # A scan from the end, not a regex: `(?:\s*[*↑↓]+|…)+$` backtracks
    # exponentially on `名称` + forty `*` + one more character (CodeQL
    # py/redos on #252), and the term is whatever a report or an MCP
    # client sends. Each step consumes one mark, so this is linear. The
    # leading pattern is anchored and has no nested repetition.
    original = (term or "").strip()
    text = _LEADING_MARKS.sub("", original, count=1).strip()
    if not text:
        return ""
    end = len(text)
    while end:
        if text[end - 1].isspace() or text[end - 1] in _FLAG_MARKS:
            end -= 1
        elif text.endswith(_ASSAY_WORDS, 0, end):
            end -= 2
        else:
            break
    stem = text[:end].rstrip()
    return stem if stem and stem != original else ""


# `lgM`, `lgG`: OCR reads the capital I of an immunoglobulin class as a
# lowercase l. Nothing in the index spells a class that way, so `EBV-lgM` lost
# its class word and answered an EBV DNA viral load through the stem alone.
# Only before a class letter that is not itself the start of a word.
_OCR_IG = re.compile(r"(?<![A-Za-z])lg(?=[GMAED](?![a-z]))")


def fold_ocr_immunoglobulin(term: str) -> str:
    """``term`` with an OCR-misread ``lgM``/``lgG``/``lgA``/``lgE``/``lgD``
    spelled ``Ig``; unchanged when there is none."""
    return _OCR_IG.sub("Ig", term or "")


# A name that says it measures an ANTIBODY. `Ab` only as a capitalised token
# of its own (`TPO Ab`, `HCV-Ab`): `AB` is a blood group and `ab` begins
# words. `抗` alone is not one either (`抗凝血酶`, `抗Xa`).
_ANTIBODY_WORDS = re.compile(r"抗体|抗體|antibod", re.I)
_ANTIBODY_TOKEN = re.compile(r"(?<![A-Za-z])Ab(?![A-Za-z])")


def says_antibody(term: str) -> bool:
    """True when ``term`` names an antibody: `梅毒螺旋体抗体`, `HIV antibody`,
    `TPO Ab`."""
    text = term or ""
    return bool(_ANTIBODY_WORDS.search(text) or _ANTIBODY_TOKEN.search(text))


# The immunoglobulin class an antibody name states (`弓形虫IgM`, `CMV-IgG`,
# `风疹IgG抗体`), and the name without it. Not a total immunoglobulin
# (`免疫球蛋白IgG`, `总IgE`, `IgA`): that is the protein, not an antibody
# against anything, and nothing is left of the name once the class goes.
_IG_CLASS = re.compile(r"(?<![A-Za-z])Ig([GMAED]\d?)(?![A-Za-z])")
_TOTAL_IG = re.compile(r"免疫球蛋白|總|总|\btotal\b|immunoglobulin", re.I)
_IG_CLASS_LEFTOVER = re.compile(r"[\s\-_]*[(（\[]\s*[)）\]]|[\s\-_:：]+$|^[\s\-_:：]+|型$")
# A specimen and a class (`脑脊液IgG`, `唾液IgA`, `serum IgM`) is that
# immunoglobulin in the specimen, a protein too. Read as an antibody,
# `脑脊液IgG` answered a Borrelia IgG antibody index, because every CSF code
# lists the fluid among its related names.
_IG_SPECIMEN_ONLY = re.compile(
    r"血清|血浆|血漿|全血|血液?|尿液?|脑脊液|腦脊液|唾液|乳汁|母乳|粪便?|糞便?|泪液|淚液|分泌物"
    r"|serum|plasma|blood|urine|csf|cerebrospinal fluid|saliva|stool|feces|faeces|milk",
    re.I,
)


def antibody_class(term: str) -> tuple[str, str]:
    """``(class, rest)``: the one class ``term`` states, lowercase (``"m"``,
    ``"g4"``), and ``term`` without it; ``("", "")`` when it states none,
    two, or names a total immunoglobulin, alone or in a specimen."""
    text = term or ""
    classes = {c.lower() for c in _IG_CLASS.findall(text)}
    if len(classes) != 1 or _TOTAL_IG.search(text):
        return "", ""
    rest = _IG_CLASS.sub(" ", text)
    while True:
        tidied = _IG_CLASS_LEFTOVER.sub("", rest).strip()
        if tidied == rest:
            break
        rest = tidied
    if not rest or _IG_SPECIMEN_ONLY.fullmatch(rest):
        return "", ""
    return classes.pop(), rest


# A row naming ONE human papillomavirus genotype: `HPV16`, `HPV 52`, `HPV高危
# 亚型31`, `人乳头瘤病毒58型`, `HPV[33]高危型`. The marker and the words that
# only qualify it (risk group, `型`, `DNA`) are dropped; exactly one number
# must be left. A word that changes the test (`mRNA`, `E6/E7`), a count
# (`14种`), a list (`16/18`, `16、18`), a finding (`感染`) or anything else
# left over means it is not one genotype, and the name goes the ordinary way.
_HPV_MARKER = re.compile(r"人类?乳头状?瘤病毒|人類?乳頭狀?瘤病毒|乳头瘤病毒|乳頭瘤病毒|\bHPV|HPV", re.I)
_HPV_NOT_ONE_TYPE = re.compile(
    r"mRNA|RNA|E\d|种|種|感染|其他|其它|other|阳|阴|陽|陰|[/+、,，;；&]|及|和|与|與|\band\b", re.I
)
_HPV_QUALIFIERS = re.compile(
    r"基因分型|基因型|分型|亚型|亞型|高危|低危|中危|高|低|中|型|DNA|核酸|检测|檢測|定性"
    r"|\bgeno-?type\b|\bsub-?type\b|\btype\b|\bhigh[- ]risk\b|\blow[- ]risk\b|\bHR\b|\bLR\b",
    re.I,
)
_HPV_COUNT_BEFORE = re.compile(r"\d(?!\d|\s*型)")
_HPV_LEFTOVER = re.compile(r"^[\s\-_.()（）\[\]【】:：]*(\d{1,2})(?:[\s.]+(\d))?[\s\-_.()（）\[\]【】:：]*$")


def hpv_genotype(term: str) -> str:
    """The one HPV genotype ``term`` names, as digits; ``""`` when it names
    none, several, or a different test.

    `人乳头瘤病毒基因分型高危5 8型` is genotype 58 with the OCR's space
    inside the number: two single digits left with only a space or a dot
    between them are joined, because a report that lists genotypes one per
    row never prints two on one.
    """
    text = term or ""
    marker = _HPV_MARKER.search(text)
    if not marker or _HPV_NOT_ONE_TYPE.search(_HPV_MARKER.sub(" ", text)):
        return ""
    # A number BEFORE the marker counts genotypes (`12 HR-HPV`, the pool of
    # twelve) unless `型` names it one (`16型人乳头瘤病毒`).
    if _HPV_COUNT_BEFORE.search(text[: marker.start()]):
        return ""
    rest = _HPV_QUALIFIERS.sub(" ", _HPV_MARKER.sub(" ", text))
    match = _HPV_LEFTOVER.match(rest)
    if not match:
        return ""
    head, tail = match.groups()
    if tail is not None:
        return head + tail if len(head) == 1 else ""
    return head.lstrip("0") or ""


class Timing(NamedTuple):
    """When a reading was drawn, as a report prints it beside the name.

    ``kind`` is ``fasting``, ``post_meal``, ``after_challenge``, ``baseline``
    (a challenge's 0-minute draw), ``trough`` or ``peak``; ``minutes`` is the
    time after the meal or the challenge, ``None`` when none was printed;
    ``said`` is the qualifier as printed, for a refusal to quote.
    """

    kind: str
    minutes: int | None
    said: str


# LOINC writes when a sample was drawn into the COMPONENT (`insulin^post
# CFst`, `glucose^2H post XXX challenge`), so a name with that word in it was
# a string the index had to know whole: `空腹血糖` resolved because ten rows
# spelled it out, and `空腹C肽`, `Fasting triglycerides` and every draw of an
# insulin release test did not. These are the words; the resolver maps them
# onto LOINC's challenge and finds the analyte's sibling code.
_TIME_UNIT = r"(?:minutes?|mins?|分钟|分鐘|'|′|hours?|hrs?|h|小时|小時)"
_TIME = rf"\d+(?:\.\d+)?\s*-?\s*{_TIME_UNIT}(?:\s*(?:post|after|后|後))?"
_MEAL = r"(?:餐后|饭后|餐後|飯後|食后|食後|post[- ]?prandial|post[- ]?meal|after (?:a )?meal)"
_CHALLENGE = r"(?:口服葡萄糖耐量试验|糖耐量试验|糖耐量試驗|糖耐量|糖耐|OGTT)"
_TIMING_PHRASES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("post_meal", re.compile(rf"{_MEAL}\s*{_TIME}|{_TIME}\s*-?\s*{_MEAL}", re.I)),
    ("after_challenge", re.compile(rf"(?:{_CHALLENGE}\s*-?\s*)?{_TIME}(?:\s*{_CHALLENGE})?", re.I)),
    ("fasting", re.compile(r"空腹时|空腹時|空腹|禁食|fasting|fasted|açlık|açlik", re.I)),
    ("post_meal", re.compile(_MEAL, re.I)),
    ("trough", re.compile(r"谷浓度|谷濃度|谷值|trough(?: level)?", re.I)),
    ("peak", re.compile(r"峰浓度|峰濃度|peak(?: level)?", re.I)),
)
# Leading the name, a trough or peak word is the analyte's own (`Peak
# expiratory flow`), never when it was drawn.
_PREFIX_KINDS = frozenset({"post_meal", "after_challenge", "fasting"})
_TIME_PARTS = re.compile(rf"(\d+(?:\.\d+)?)\s*-?\s*({_TIME_UNIT})", re.I)
_TIMING_SEPARATORS = " \t,，:：_-"
# A challenge series runs for hours, not a day: `24小时尿蛋白` is a 24-hour
# collection, a duration LOINC keeps on another axis, not a draw 24 hours
# after a challenge.
_MAX_TIMED_MINUTES = 240
# No printed name is longer; past it the scan below is not worth running.
_MAX_TIMED_NAME = 64


def _timing_of(kind: str, said: str) -> Timing | None:
    found = _TIME_PARTS.search(said)
    if kind in ("post_meal", "after_challenge") and found:
        number, unit = float(found.group(1)), found.group(2).lower()
        minutes = round(number if unit[0] in "m分'′" else number * 60)
        if minutes > _MAX_TIMED_MINUTES:
            return None
        if kind == "after_challenge" and minutes == 0:
            return Timing("baseline", 0, said)
        return Timing(kind, minutes, said)
    return Timing(kind, None, said)


def _glued_latin(left: str, right: str) -> bool:
    """Two Latin runs with nothing between them are one word: `2hPG`,
    `5-HT` (`5-H` reads as five hours), `Insulin2h`."""
    return bool(left) and bool(right) and left[-1].isascii() and left[-1].isalnum() \
        and right[0].isascii() and right[0].isalnum()


def split_timing(term: str) -> tuple[str, Timing] | None:
    """``(name, timing)`` when ``term`` says when it was drawn; ``None`` otherwise.

    ``空腹C肽`` → ``("C肽", fasting)``, ``胰岛素(120min)`` → ``("胰岛素",
    after_challenge 120)``, ``Glucose 2h post meal`` → ``("Glucose",
    post_meal 120)``, ``Vancomycin trough`` → ``("Vancomycin", trough)``.
    The qualifier is read in brackets at the end, at the end, or leading the
    name; trough and peak only after it.
    """
    text = unicodedata.normalize("NFKC", term or "").strip()
    if not text or len(text) > _MAX_TIMED_NAME:
        return None

    def found(stem: str, kind: str, said: str) -> tuple[str, Timing] | None:
        stem = stem.strip(_TIMING_SEPARATORS)
        if not any(ch.isalpha() for ch in stem):
            return None
        timing = _timing_of(kind, said)
        return (stem, timing) if timing else None

    bracket = TRAILING_PARENTHETICAL.search(text)
    if bracket:
        inside = bracket.group(1).strip()
        for kind, phrase in _TIMING_PHRASES:
            if phrase.fullmatch(inside):
                return found(text[:bracket.start()], kind, inside)
    # The longest qualifier that ends the name: `2h post meal`, not `post meal`.
    for start in range(1, len(text)):
        for kind, phrase in _TIMING_PHRASES:
            if phrase.fullmatch(text, start):
                stem = text[:start]
                if stem.rstrip(_TIMING_SEPARATORS) == stem and _glued_latin(stem, text[start:]):
                    break
                return found(stem, kind, text[start:])
    for kind, phrase in _TIMING_PHRASES:
        if kind not in _PREFIX_KINDS:
            continue
        lead = phrase.match(text)
        if lead:
            rest = text[lead.end():]
            if rest.lstrip(_TIMING_SEPARATORS) == rest and _glued_latin(lead.group(), rest):
                return None
            return found(rest, kind, lead.group())
    return None


def split_trailing_parenthetical(term: str) -> tuple[str, str]:
    """``"空腹血糖(GLU)"`` → ``("空腹血糖", "GLU")``; ``("", "")`` when there is none.

    A lab report writes the analyte and its abbreviation together far more often
    than not: on the hosted platform's production data, 147 of 868 distinct
    indicator names were this shape, and 70 of those carried no code at all.
    Both halves are returned because neither is reliably the answer: see
    ``OfflineResolver.resolve`` for the rule that decides between them.
    """
    match = TRAILING_PARENTHETICAL.search(term or "")
    if not match:
        return "", ""
    inside = match.group(1).strip()
    # The parenthetical must look like a NAME, not a unit. `中性粒细胞(%)` is a
    # differential percentage whose stem answers the ABSOLUTE-count code
    # (751-8) while the value is a fraction: stripping it would turn an honest
    # miss into a confidently wrong answer, which is the failure this project
    # scores worst. Requiring a letter keeps `(ALT)` and `(10*9/L)` (which does
    # name a unit, but is at least a token the index can be asked about) while
    # rejecting `(%)`, `(+)` and `(-)`.
    if not any(ch.isalpha() for ch in inside):
        return "", ""
    return TRAILING_PARENTHETICAL.sub("", term).strip(), inside
