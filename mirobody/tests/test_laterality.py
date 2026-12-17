"""#449: a reading's side of the body, from the page to its code.

LOINC puts the side in SYSTEM (`Eye.right`, `Eye.left`), so the left eye's
axial length is another code than the right eye's. An eye report prints one
name for both eyes and the side above each column. Before this, the bundle
had no eye codes at all, the resolver read the side as noise, and the two
eyes' rows of one file shared one identity, so the left eye was dropped as a
repeat. These pin each piece; the database half is in
`test_postgres_regressions.py`.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from mirobody import standardize
from mirobody.kernel.lexical import SIDE_BOTH, SIDE_LEFT, SIDE_RIGHT, heading_side, printed_side


@pytest.mark.parametrize("text, side, rest", [
    ("右眼眼压", SIDE_RIGHT, "眼压"),
    ("眼压(右)", SIDE_RIGHT, "眼压"),
    ("IOP OD", SIDE_RIGHT, "IOP"),
    ("IOP OS", SIDE_LEFT, "IOP"),
    ("轴长值 OD | 右", SIDE_RIGHT, "轴长值"),
    ("Right eye Intraocular pressure", SIDE_RIGHT, "Intraocular pressure"),
    ("Left ventricular ejection fraction", SIDE_LEFT, "ventricular ejection fraction"),
    ("乳腺左侧", SIDE_LEFT, "乳腺"),
    ("左右眼", SIDE_BOTH, ""),
    ("双眼", SIDE_BOTH, ""),
    # The abbreviation's bracket stays: the side's delimiters are trimmed,
    # and a bracket is one, so `Axial length (AL) OD` left `Axial length (AL`.
    ("Axial length (AL) OD", SIDE_RIGHT, "Axial length (AL)"),
    ("OD Axial length (AL)", SIDE_RIGHT, "Axial length (AL)"),
    ("Axial length [AL] OS", SIDE_LEFT, "Axial length [AL]"),
    ("眼压(IOP) 右", SIDE_RIGHT, "眼压(IOP)"),
    ("眼压(IOP)右", SIDE_RIGHT, "眼压(IOP)"),
    # A side in the brackets takes them with it; an unclosed one stays so.
    ("Axial length (OD)", SIDE_RIGHT, "Axial length"),
    ("Axial length (AL OD", SIDE_RIGHT, "Axial length (AL"),
])
def test_a_printed_side_is_read_and_taken_off_the_name(text, side, rest):
    found = printed_side(text)
    assert found.side == side
    if rest:
        assert found.rest == rest


@pytest.mark.parametrize("text", [
    # Two sides stated, or none: no side.
    "OD/OS", "右 左",
    # Letters a side word is made of, inside another word.
    "OD值", "左旋肉碱", "左甲状腺素", "右美沙芬", "FVC(L)", "Os calcis", "LV EF", "血红蛋白",
    # 左右 closing a phrase is "about", not two sides and not the right one.
    "血糖5.6左右", "病程大约10天左右", "心率80次/分左右", "左右",
])
def test_no_side_is_read_where_none_or_two_are_printed(text):
    assert printed_side(text).side == ""


def test_a_heading_lends_its_side_only_to_a_name_that_states_none():
    assert heading_side("Comp. AL", "轴长值 OS | 左") == SIDE_LEFT
    assert heading_side("IOP OD", "OS") == ""  # the name's own side is read from the name
    assert heading_side("Comp. AL", "角膜曲率值") == ""
    assert heading_side("血红蛋白", "入院记录：病程大约10天左右") == ""


#: An exam's title that names both of a paired organ among other organs:
#: `双肾` is the exam's scope, not a column of one side, so the liver under it
#: is no side's.
_EXAM = "体检肝胆胰脾双肾彩超检查"


@pytest.mark.parametrize("name, heading, side", [
    ("肝脏", _EXAM, ""),
    ("胆囊", _EXAM, ""),
    ("胰腺", _EXAM, ""),
    ("脾脏", "肝胆胰脾双肾彩超", ""),
    ("肾脏", _EXAM, SIDE_BOTH),
    ("膀胱", "双肾输尿管膀胱彩超", ""),
    ("腋窝淋巴结", "双乳腺彩超", ""),
    ("乳腺结节", "双乳腺彩超", SIDE_BOTH),
    ("股总动脉内中膜厚度", "双下肢动脉彩超", ""),
    ("峡部厚度", "双侧甲状腺彩超", ""),
    # A both-sides heading of its own still reaches every reading under it.
    ("K1", "双眼", SIDE_BOTH),
    # `双眼` is the organ, both eyes, not the `双侧` of an organ after it:
    # these read `角`, `生` and `测` as the organ and lent no side to `K1`.
    ("K1", "双眼角膜曲率值", SIDE_BOTH),
    ("Comp. AL", "双眼生物测量", SIDE_BOTH),
    ("K1", "双眼测量", SIDE_BOTH),
    ("纯音听阈", "双耳听力检查", SIDE_BOTH),
    ("K1", "左右眼", SIDE_BOTH),
    ("K1", "角膜曲率值 OU", SIDE_BOTH),
    ("Comp. AL", "轴长值 OU | 双", SIDE_BOTH),
    ("Comp. AL", "双 轴长值", SIDE_BOTH),
    ("颈总动脉内中膜厚度", "颈部血管彩超（双侧）", SIDE_BOTH),
    # One side on an organ is a section of the report by side: 左肾 over 长径.
    ("长径", "左肾", SIDE_LEFT),
    ("长径", "右肾", SIDE_RIGHT),
])
def test_an_exam_title_lends_both_sides_only_to_the_organ_it_names(name, heading, side):
    assert heading_side(name, heading) == side


def test_an_exam_title_does_not_split_an_organ_it_does_not_name():
    from mirobody.collect import observations

    file = observations.Provenance("extracted", observations.SOURCE_FILE, "th_files:synthetic")
    at = datetime(2026, 11, 1, tzinfo=UTC)

    def prepared(name, panel):
        draft = observations.Draft(name_text=name, value_text="形态大小正常", panel_text=panel, observed_start=at)
        return observations.prepare(draft, file, "1", "UTC", now=at)

    liver = prepared("肝脏", _EXAM)
    assert liver["local_key"] == prepared("肝脏", "检查描述")["local_key"]
    assert prepared("肾脏", _EXAM)["local_key"].endswith("|bilateral")
    coded = [standardize.code("肝脏", name_key=liver["name_key"], local_key=liver["local_key"],
                              value_kind=liver["value_kind"], value_text="形态大小正常", panel_text=panel)
             for panel in (_EXAM, "检查描述")]
    assert coded[0].series_id == coded[1].series_id
    assert coded[0].decision_id == coded[1].decision_id


def test_an_about_in_the_heading_leaves_an_unsided_decision_as_it_was():
    """`左右` read as the right side put `side=right` into a haemoglobin's
    decision id and `|right` onto its local series."""
    plain, about = _code("血红蛋白", "g/L", "血常规"), _code("血红蛋白", "g/L", "入院记录：病程大约10天左右")
    assert (plain.decision_id, plain.series_id) == (about.decision_id, about.series_id)


# ── the resolver ──────────────────────────────────────────────────────────────

@pytest.mark.parametrize("name, unit, code", [
    ("IOP OD", "mmHg", "79892-6"),
    ("IOP OS", "mmHg", "79893-4"),
    ("右眼眼压", "mmHg", "79892-6"),
    ("眼压(左)", "mmHg", "79893-4"),
    ("Right eye Intraocular pressure", "mmHg", "79892-6"),
    ("Axial length OS", "mm", "66067-0"),
    # `left` alone resolves, so the bracket read two analytes and the unit
    # then chose body height; the side word is no analyte.
    ("Axial length (left)", "mm", "66067-0"),
    ("Axial Length (right)", "mm", "64742-0"),
])
def test_a_side_the_name_states_picks_that_sides_code(name, unit, code):
    from mirobody.kernel.resolver import resolve_reading

    assert resolve_reading(name, None, unit).loinc == code


@pytest.mark.parametrize("name, unit, side, code", [
    ("眼轴长度", "mm", SIDE_RIGHT, "64742-0"),
    ("眼轴长度", "mm", SIDE_LEFT, "66067-0"),
    ("IOP", "mmHg", SIDE_LEFT, "79893-4"),
    # LOINC lists `Axial length` among Body height's related names; a side
    # says which axial length.
    ("Axial length", "mm", SIDE_RIGHT, "64742-0"),
    ("角膜曲率", "D", SIDE_LEFT, "79814-0"),
])
def test_a_side_the_heading_states_picks_that_sides_code(name, unit, side, code):
    from mirobody.kernel.resolver import resolve_reading

    assert resolve_reading(name, None, unit, side=side).loinc == code


def test_a_name_with_one_code_per_side_and_no_side_printed_is_not_guessed():
    """`眼轴长度` answered the right eye's code: LOINC's Chinese variant lists
    that spelling under 64742-0 only."""
    from mirobody.kernel.resolver import resolve, resolve_reading
    from mirobody.kernel.resolver import unresolved_kind, unresolved_reason

    for found in (resolve("眼轴长度"), resolve_reading("眼轴长度", "23.4", "mm")):
        assert not found.loinc and found.method == "refused"
        assert unresolved_kind(found) == "side"
        assert "side" in unresolved_reason(found)


def test_a_side_moves_only_a_measurement_that_has_sides():
    from mirobody.kernel.resolver import resolve_reading

    # A blood test has no side; a heading's side changes nothing.
    assert resolve_reading("血红蛋白", "140", "g/L", side=SIDE_LEFT).loinc == "718-7"
    # The heart's left and right are two structures: a heading's side does
    # not move the left ventricle's ejection fraction.
    assert resolve_reading("射血分数", "62", "%", side=SIDE_RIGHT).loinc == "18043-0"
    assert resolve_reading("LVEF", "62", "%").loinc == "18043-0"


def test_side_variant_names_the_same_measurement_on_the_other_side():
    from mirobody.kernel.resolver import get_resolver

    resolver = get_resolver()
    assert resolver.side_variant("64742-0", SIDE_LEFT) == "66067-0"
    assert resolver.side_variant("66067-0", SIDE_LEFT) == "66067-0"
    assert resolver.side_variant("718-7", SIDE_LEFT) == "718-7"
    assert resolver.side_variant("", SIDE_LEFT) == ""


def test_a_fetal_organ_does_not_outrank_the_persons_own():
    """`左肾` answered a fetal kidney (11825-7) once obstetric ultrasound
    joined the bundle. The fetus as a whole keeps its rank: a neural tube
    defect risk is the fetus's."""
    from mirobody.kernel.resolver import get_resolver, resolve

    left_kidney = resolve("左肾")
    assert left_kidney.loinc
    assert not get_resolver()._axis_row(get_resolver()._row_for_code(left_kidney.loinc))[4].endswith("^Fetus")
    assert resolve("神经管缺损风险").loinc == "48803-1"
    assert resolve("双顶径").loinc == "11820-8"


@pytest.mark.parametrize("name", ["视力", "骨密度", "T-score"])
def test_names_the_new_codes_would_answer_with_a_guess_abstain(name):
    """`视力` posts only near-acuity codes and a report's 视力 is a distance
    chart; every T-score code names a site and `骨密度` names none."""
    from mirobody.kernel.resolver import resolve
    from mirobody.kernel.resolver import unresolved_kind

    found = resolve(name)
    assert not found.loinc and unresolved_kind(found) == "ambiguous"


def test_the_codes_the_2026_09_cut_lost_are_back():
    from mirobody.kernel.resolver import resolve, resolve_reading

    assert resolve_reading("CD4+ T cells", "650", "cells/uL").loinc == "24467-3"
    assert resolve("肝脏硬度").loinc == "77615-3"


# ── the coder ─────────────────────────────────────────────────────────────────

def _code(name, unit, panel="", alias=None):
    key = standardize.name_key(name)
    return standardize.code(
        name, name_key=key, local_key=f"{key}|{unit}", value_kind="quantity", value_text="23.4",
        unit_text=unit, unit_ucum=unit, value_num=23.4, alias=alias, panel_text=panel,
    )


def test_the_coder_codes_each_eye_to_its_own_series_from_the_heading():
    right, left = _code("眼轴长度", "mm", "轴长值 OD | 右"), _code("眼轴长度", "mm", "轴长值 OS | 左")
    assert (right.code, left.code) == ("64742-0", "66067-0")
    assert right.series_id != left.series_id
    assert right.decision_id != left.decision_id
    assert "side=left" in left.evidence


def test_with_no_side_printed_the_reading_asks_which_side():
    coding = _code("眼轴长度", "mm")
    assert coding.outcome == standardize.OUTCOME_NEEDS_INPUT
    assert coding.reason == "side:unstated"
    assert coding.code is None and coding.series_id == "local:" + "眼轴长度|mm"


def test_a_decision_without_a_side_keeps_the_id_it_had():
    assert standardize.decision_id("k", "mm", "quantity", "r", "rule") == standardize.decision_id(
        "k", "mm", "quantity", "r", "rule", "")
    assert standardize.decision_id("k", "mm", "quantity", "r", "rule") != standardize.decision_id(
        "k", "mm", "quantity", "r", "rule", SIDE_LEFT)


def test_an_alias_confirmed_on_one_eye_codes_the_other_eye_to_its_side():
    alias = standardize.Alias("user", standardize.LOINC_SYSTEM, "64742-0")
    assert _code("Comp. AL", "mm", "OS", alias=alias).code == "66067-0"
    assert _code("Comp. AL", "mm", "OD", alias=alias).code == "64742-0"


def test_an_alias_confirmed_on_one_eye_does_not_take_both_eyes():
    # `OU` has no code; the right eye's alias kept its code for it.
    alias = standardize.Alias("user", standardize.LOINC_SYSTEM, "64742-0")
    both = _code("眼轴长度", "mm", "轴长值 OU | 双眼", alias=alias)
    assert (both.outcome, both.reason, both.code) == (standardize.OUTCOME_NEEDS_INPUT, "side:unstated", None)


@pytest.mark.parametrize("panel", ["双眼角膜曲率值", "双眼生物测量", "双眼测量", "双眼"])
def test_a_one_eye_alias_does_not_code_a_reading_under_a_both_eyes_title(panel):
    alias = standardize.Alias("user", standardize.LOINC_SYSTEM, "28994-2")
    coded = _code("K1", "D", panel, alias=alias)
    assert (coded.outcome, coded.reason, coded.code) == (standardize.OUTCOME_NEEDS_INPUT, "side:unstated", None)


def test_a_both_eyes_heading_asks_rather_than_answering_body_height():
    """`Axial length` has a code for each eye and none for both; under
    `IOLMaster OU` the sideless answer, Body height (8302-2), stood."""
    from mirobody.kernel.resolver import resolve_reading

    both = resolve_reading("Axial length", "23.47", "mm", side=SIDE_BOTH)
    assert (both.loinc, both.reason_kind) == ("", "side")
    coded = _code("Axial length", "mm", "IOLMaster OU")
    assert (coded.outcome, coded.reason, coded.code) == (standardize.OUTCOME_NEEDS_INPUT, "side:unstated", None)
    assert [_code("Axial length", "mm", f"IOLMaster {s}").code for s in ("OD", "OS")] == ["64742-0", "66067-0"]
    # A measurement with no sides keeps its sideless code under any heading.
    assert resolve_reading("Glucose", "5.1", "mmol/L", side=SIDE_BOTH).loinc == resolve_reading("Glucose", "5.1", "mmol/L").loinc


@pytest.mark.parametrize("name", ["Axial length", "AXIAL LENGTH", "ＡＸＩＡＬ　ＬＥＮＧＴＨ"])
def test_a_name_coded_only_per_side_asks_with_no_side_anywhere(name):
    """The two eyes' codes are the only ones whose COMPONENT is `Axial
    length`, and LOINC lists it among Body height's related names: with no
    OD or OS printed and no heading, `Axial length 23.47 mm` was body height
    (8302-2), as `眼轴长度` was the right eye before it asked."""
    from mirobody.kernel.resolver import resolve, resolve_reading, unresolved_kind

    for found in (resolve(name), resolve_reading(name, "23.47", "mm")):
        assert (found.loinc, unresolved_kind(found), found.rejected_code) == ("", "side", "8302-2")
    coded = _code(name, "mm")
    assert (coded.outcome, coded.reason, coded.code) == (standardize.OUTCOME_NEEDS_INPUT, "side:unstated", None)
    assert [_code(name, "mm", f"IOLMaster {s}").code for s in ("OD", "OS")] == ["64742-0", "66067-0"]


@pytest.mark.parametrize("name", ["Axial length (AL)", "Axial length AL", "Axial length - AL", "Axial length (both)"])
def test_a_name_with_its_abbreviation_is_read_as_the_name_for_its_side(name):
    """`Axial length (AL)` was answered by its stem, body height, and the
    side checks looked the whole string up as a COMPONENT and found none:
    23.47 mm was stored as 8302-2, 0.02347 m, under OD, OS, OU or nothing.
    `Axial length (both)` was two analytes until the unit chose body height,
    after the side had been checked."""
    from mirobody.kernel.resolver import resolve_reading, unresolved_kind

    for side in ("", SIDE_BOTH):
        found = resolve_reading(name, "23.47", "mm", side=side)
        assert (found.loinc, unresolved_kind(found)) == ("", "side")
    for panel in ("", "IOLMaster OU"):
        coded = _code(name, "mm", panel)
        assert (coded.outcome, coded.reason, coded.code) == (standardize.OUTCOME_NEEDS_INPUT, "side:unstated", None)
    assert [_code(name, "mm", f"IOLMaster {s}").code for s in ("OD", "OS")] == ["64742-0", "66067-0"]


@pytest.mark.parametrize("name, code", [
    ("Axial length (AL) OD", "64742-0"),
    ("OD Axial length (AL)", "64742-0"),
    ("Axial length OD (AL)", "64742-0"),
    ("Axial length (AL) OS", "66067-0"),
    ("Axial length（AL）OS", "66067-0"),
    ("Axial length AL OD", "64742-0"),
    ("Axial length - AL OS", "66067-0"),
    ("右眼 Axial length (AL)", "64742-0"),
])
def test_a_side_printed_beside_a_name_s_abbreviation_codes_that_side(name, code):
    """`Axial length (AL)` under an OD heading was the right eye's, and the
    same name with OD printed beside it was asked: the name less its side
    was `Axial length (AL`, and `Axial length AL`, whole, answered nothing
    to read its half by."""
    from mirobody.kernel.resolver import resolve, resolve_reading

    assert resolve(name).loinc == resolve_reading(name, "23.47", "mm").loinc == code
    assert _code(name, "mm").code == code


def test_both_eyes_printed_beside_an_abbreviation_still_ask():
    coded = _code("Axial length (AL) OU", "mm")
    assert (coded.outcome, coded.code) == (standardize.OUTCOME_NEEDS_INPUT, None)
    assert coded.reason == _code("Axial length OU", "mm").reason


def test_a_name_whose_half_names_its_answer_keeps_it():
    from mirobody.kernel.resolver import resolve_reading

    assert resolve_reading("Hemoglobin (HGB)", "14", "g/dL").loinc == resolve_reading("Hemoglobin", "14", "g/dL").loinc


def test_only_a_name_of_one_paired_structure_asks_for_its_side():
    from mirobody.kernel.resolver import resolve, resolve_reading, unresolved_kind

    # Body height's own name keeps body height.
    assert resolve_reading("Body height", "170", "cm").loinc == "8302-2"
    # `Function` is the COMPONENT of sided codes on eight structures (optic
    # nerve, macula, cones): a side alone would not say which, so the name
    # is not asked about its side.
    assert unresolved_kind(resolve("Function")) != "side"


def test_a_side_in_the_name_reaches_the_panel_as_a_heading_side_does():
    # The panel lists `K1`; `K1 OS` folded to `k1 os` and found no row.
    in_heading = _code("K1", "D", "角膜曲率值 OS")
    in_name = _code("K1 OS", "D", "角膜曲率值")
    assert in_heading.code == in_name.code == "28996-7"


def test_a_bracketed_side_codes_the_eye_not_body_height():
    assert _code("Axial length (left)", "mm", "IOLMaster").code == "66067-0"


# ── the file pipeline ─────────────────────────────────────────────────────────

def test_two_sides_with_one_value_stay_two_readings():
    pytest.importorskip("dotenv", reason="table_indicators imports the [app] config stack")
    from mirobody.collect.files.services.table_indicators import same_analyte, same_reading

    right = {"original_indicator": "Comp. AL", "value": "23.47", "panel": "轴长值 OD | 右"}
    left = {"original_indicator": "Comp. AL", "value": "23.47", "panel": "轴长值 OS | 左"}
    assert not same_reading(right, left)
    assert same_reading(right, dict(right))
    assert not same_analyte("K1(右)", "K1(左)")
    assert not same_analyte("IOP OD", "IOP OS")
    assert not same_analyte("眼压(右)", "眼压(左)")
    # Unchanged where no side is printed.
    assert same_analyte("血红蛋白（HGB）", "HGB")


def test_the_extraction_reads_a_heading_s_side_as_the_writer_does():
    pytest.importorskip("dotenv", reason="table_indicators imports the [app] config stack")
    from mirobody.collect.files.services.table_indicators import printed

    assert printed({"original_indicator": "肝脏", "value": "正常", "panel": _EXAM}).side == ""
    assert printed({"original_indicator": "肾脏", "value": "正常", "panel": _EXAM}).side == SIDE_BOTH
    assert printed({"original_indicator": "Comp. AL", "value": "23.47", "panel": "轴长值 OS | 左"}).side == SIDE_LEFT


def test_the_writer_keeps_an_uncoded_left_and_right_in_two_local_series():
    from mirobody.collect import observations

    file = observations.Provenance("extracted", observations.SOURCE_FILE, "th_files:synthetic")
    at = datetime(2026, 11, 1, tzinfo=UTC)

    def prepared(name, panel):
        draft = observations.Draft(name_text=name, value_text="41.36", unit_text="D", panel_text=panel,
                                   observed_start=at)
        return observations.prepare(draft, file, "1", "UTC", now=at)

    right, left = prepared("K1", "角膜曲率值 OD | 右"), prepared("K1", "角膜曲率值 OS | 左")
    assert right["name_key"] == left["name_key"]
    assert right["local_key"] != left["local_key"]
    assert left["local_key"].endswith("|left")
    # A name that states its side is already its own series; no suffix.
    assert not prepared("IOP OS", "OS")["local_key"].endswith("|left")
    assert prepared("K1", "角膜曲率值")["local_key"] == right["local_key"].rsplit("|", 1)[0]


# ── the cut ───────────────────────────────────────────────────────────────────

def _row(code, cls, system, *, scale="Qn", prop="Len", component="axial length", method="", order="Observation",
         status="ACTIVE"):
    return {"LOINC_NUM": code, "CLASS": cls, "CLASSTYPE": "2", "STATUS": status, "COMPONENT": component,
            "PROPERTY": prop, "TIME_ASPCT": "Pt", "SYSTEM": system, "SCALE_TYP": scale, "METHOD_TYP": method,
            "ORDER_OBS": order, "EXTERNAL_COPYRIGHT_NOTICE": "", "LONG_COMMON_NAME": component}


def test_the_cut_keeps_a_reading_family_s_readings_and_drops_its_paperwork():
    from standardize_build.loinc_cut import gate

    assert gate(_row("64742-0", "EYE.PX", "Eye.right")) == ""
    assert gate(_row("x1", "EYE.PX", "Eye.right", scale="Nom")) == "reading:scale"
    assert gate(_row("x2", "EYE.PX", "Eye.right", order="Order")) == "reading:order"
    assert gate(_row("x3", "EYE.PX", "Eye.right", prop="TmStp")) == "reading:when-or-who"
    assert gate(_row("x4", "EYE.GLASSES", "Eye.right")) == "reading:not-the-person"
    assert gate(_row("x5", "SPEC", "Ser", component="Specimen collection time")) == "reading:specimen-bookkeeping"
    assert gate(_row("x6", "RAD", "Chest", component="Fluoroscopy time")) == "reading:procedure-metric"


@pytest.mark.parametrize("cls, system, component, method, why", [
    # Computed from other measurements: its related names list each of them,
    # so `头围` answered a fetal weight formula. Dated from the mother's own
    # dates, a gestational age is kept.
    ("OB.US", "^Fetus", "Body weight", "US+Estimated from AC&BPD&FL&HC", "reading:derived-estimate"),
    ("OB.US", "^Fetus", "Gestational age", "US+Estimated from last menstrual period", ""),
    ("OB.US", "^Fetus", "Body weight", "US+Estimated", ""),
    # An incubator's settings and a refraction instrument's mode.
    ("NEONAT", "Infant microenvironment.incubator", "Fan speed", "", "reading:device-setting"),
    ("EYE.REFRACTION", "Eye.right", "Cylinder mode", "", "reading:device-setting"),
    # The sample's quality and the water around it, not the person.
    ("SPEC", "Ser/Plas", "Sample hemolyzed", "", "reading:specimen-bookkeeping"),
    ("SPEC", "Water", "Hardness", "", "reading:environment"),
    # A laboratory stimulation: `TNF-α` answered it over the serum cytokine.
    ("CELLMARK", "Bld", "Cells.CD4.Tumor necrosis factor.alpha-expressing/Cells.CD4", "",
     "reading:functional-assay"),
    ("CELLMARK", "Bld", "Cells.CD4", "", ""),
])
def test_the_cut_drops_what_was_computed_set_or_stimulated(cls, system, component, method, why):
    from standardize_build.loinc_cut import gate

    assert gate(_row("z", cls, system, component=component, method=method)) == why


def test_the_cut_drops_what_is_not_about_the_person():
    from standardize_build.loinc_cut import not_the_person

    assert not_the_person(_row("y1", "BLDBK", "RBC^BPU", scale="Ord")) == "foreign:product-unit"
    assert not_the_person(_row("y2", "BLDBK", "Dose", prop="Vol")) == "foreign:transfused"
    assert not_the_person(_row("y3", "DEVICES", "{Device}", scale="Nom", component="Serial number")) == \
        "foreign:device-attribute"
    assert not_the_person(_row("y4", "CHEM", "Ser/Plas", prop="MCnc", component="Glucose")) == ""
    # A kept panel subclass that tests a product unit.
    from standardize_build.loinc_cut import gate
    assert gate(_row("y5", "PANEL.MICRO", "Platelets^BPU", scale="-")) == "foreign:product-unit"


def test_a_side_set_is_kept_whole_or_the_build_fails():
    from standardize_build.loinc_cut import broken_side_sets, cut_rows, side_sets

    rows = [_row("r", "EYE.PX", "Eye.right"), _row("l", "EYE.PX", "Eye.left"),
            _row("u", "EYE.PX", "Eye", component="intraocular pressure"),
            _row("k", "OB.US", "Kidney.left^Fetus", component="diameter"),
            _row("k2", "OB.US", "Kidney.right^Fetus", component="diameter")]
    assert sorted(side_sets(rows)) == [["k", "k2"], ["l", "r"]]
    assert broken_side_sets(rows, {"r", "l", "k", "k2"}, set()) == []
    assert broken_side_sets(rows, {"r"}, set()) == [["l", "r"]]
    # A member out for its licence notice does not break its set.
    assert broken_side_sets(rows, {"r"}, {"l"}) == []

    kept, _out, _reasons = cut_rows(rows, {})
    assert {r["LOINC_NUM"] for r in kept} == {"r", "l", "u", "k", "k2"}
    # The left eye out (here as an order code) and the right eye kept.
    with pytest.raises(SystemExit):
        cut_rows([*rows[:1], _row("l", "EYE.PX", "Eye.left", order="Order")], {})
