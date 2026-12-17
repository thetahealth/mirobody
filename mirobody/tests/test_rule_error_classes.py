"""Classes of wrong answer the rules gave with full confidence, and the rule
that closes each one.

Found by comparing the rules with a second opinion on real report lines: where
the two disagreed, the rules were usually the ones wrong, and the wrong answers
fell into a handful of shapes. Each class below pins what the rule now answers
and what it must leave alone. The names are written for these tests, in the
shapes reports print.
"""

from __future__ import annotations

import unicodedata

import pytest

from mirobody.kernel.lexical import antibody_class, fold_ocr_immunoglobulin, hpv_genotype, says_antibody
from mirobody.kernel.resolver import get_resolver, resolve, resolve_reading
from mirobody.kernel.units import normalize_unit
from mirobody.kernel.value_scale import classify_value


def code(name: str, value: str | None = None, unit: str | None = None) -> str:
    hit = resolve_reading(name, value, unit)
    return hit.loinc if hit.method == "lexical" else ""


def component(loinc: str) -> str:
    resolver = get_resolver()
    return resolver._component_of(loinc) if loinc else ""


class TestHpvGenotype:
    """A genotyping report prints one type per row. The index answered most
    of them with a pool of types (`HPV26` the sixteen-type high-risk pool,
    `HPV 6` the 6+11+42+43+44 one) or with nothing (`HPV 52`)."""

    @pytest.mark.parametrize("printed, genotype", [
        ("HPV16", "16"), ("HPV 52", "52"), ("HPV-33", "33"), ("HPV高危亚型31", "31"),
        ("HPV低危型-6", "6"), ("HPV[58]高危型", "58"), ("人乳头瘤病毒39型", "39"),
        ("人乳头瘤病毒(HPV)45型", "45"), ("HPV type 18", "18"), ("16型人乳头瘤病毒", "16"),
        ("人乳头瘤病毒基因分型高危5 6型(HPV-DNA)", "56"),
    ])
    def test_one_genotype_is_read(self, printed, genotype):
        assert hpv_genotype(printed) == genotype

    @pytest.mark.parametrize("printed", [
        "HPV16/18", "HPV16、18", "HPV 6 11", "高危型HPV", "高危型HPV(14种)", "12 HR-HPV",
        "HPV16(E6/E7 mRNA)", "HPV感染", "HPV其他高危型", "HPV高危阳性", "HPV 16 DNA viral load",
    ])
    def test_a_pool_a_count_or_another_test_is_not_a_genotype(self, printed):
        assert hpv_genotype(printed) == ""

    @pytest.mark.parametrize("printed, expected", [
        ("HPV26", "61374-5"),
        ("HPV 6", "61393-5"),
        ("HPV 31", "61375-2"),
        ("HPV高危亚型52", "61382-8"),
        ("人乳头瘤病毒基因分型高危5 8型(HPV-DNA)", "61384-4"),
    ])
    def test_the_genotypes_own_code(self, printed, expected):
        assert resolve(printed).loinc == expected
        assert component(expected).startswith("human papilloma virus ")

    def test_curated_rows_keep_their_code(self):
        # #358 chose the cervical codes for 16 and 18; every spelling agrees.
        assert {resolve(n).loinc for n in ("HPV16", "HPV 16", "HPV-16型", "人乳头瘤病毒16型")} == {"77399-4"}
        assert resolve("HPV18").loinc == "77400-0"

    @pytest.mark.parametrize("printed", ["HPV 81", "HPV低危亚型61", "人乳头瘤病毒43型"])
    def test_a_genotype_loinc_has_no_code_for_is_refused_as_uncoded(self, printed):
        hit = resolve(printed)
        assert hit.loinc == "" and hit.reason_kind == "uncoded"

    def test_a_pool_name_still_answers_the_pool(self):
        assert resolve("高危型HPV").loinc == "30167-1"
        assert resolve("12 HR-HPV").loinc == "71431-1"


class TestAntibodyNamed:
    """130 derived Chinese aliases drop `抗体` from their target
    (`梅毒螺旋体抗体` -> `Treponema pallidum`), and the key they reach posts
    the organism: an antibody result was filed as the organism detected."""

    @pytest.mark.parametrize("name, analyte", [
        ("梅毒螺旋体抗体", "treponema pallidum ab"),
        ("风疹病毒抗体", "rubella virus ab"),
        ("肺炎支原体抗体", "mycoplasma pneumoniae ab"),
        ("巨细胞病毒抗体", "cytomegalovirus ab"),
        ("甲型流感病毒抗体", "influenza virus a ab"),
    ])
    def test_an_antibody_name_answers_an_antibody(self, name, analyte):
        assert component(resolve(name).loinc) == analyte

    def test_no_antibody_code_means_no_code(self):
        # LOINC's code is for the receptor antibody; the name's alias target
        # is acetylcholine itself, which must not answer.
        assert resolve("乙酰胆碱抗体").loinc == ""

    @pytest.mark.parametrize("name", ["梅毒螺旋体抗体", "HIV antibody", "TPO Ab", "HCV-Ab", "抗体筛查"])
    def test_says_antibody(self, name):
        assert says_antibody(name)

    @pytest.mark.parametrize("name", ["AB型", "ABO血型", "抗凝血酶III", "抗Xa活性", "Abdominal girth", "Abs neutrophils"])
    def test_does_not_say_antibody(self, name):
        assert not says_antibody(name)


class TestImmunoglobulinClass:
    """`巨细胞病毒抗体-IgM` answered the cytomegalovirus organism and `EB病毒
    -IgG` an EBV DNA load: the class word resolved to nothing on its own and
    the seam kept the other half. A class named is a class answered, or no
    code, so an IgM never joins the IgG series of the same infection."""

    @pytest.mark.parametrize("name, cls", [
        ("巨细胞病毒抗体-IgM", ".igm"), ("巨细胞病毒IgG", ".igg"), ("弓形虫IgM", ".igm"),
        ("EBV-IgM", ".igm"), ("EB病毒-IgG", ".igg"), ("类风湿因子IgA型", ".iga"),
    ])
    def test_the_named_class_is_answered(self, name, cls):
        assert component(resolve(name).loinc).endswith(cls)

    def test_never_a_combined_class(self):
        assert "&" not in component(resolve("EB病毒-IgG").loinc)

    @pytest.mark.parametrize("name, expected", [
        ("Иммуноглобулин Е (IgE)", "13834-7"),
        ("Иммуноглобулин E", "13834-7"),
    ])
    def test_a_total_immunoglobulin_is_not_an_antibody_class(self, name, expected):
        assert resolve(name).loinc == expected

    @pytest.mark.parametrize("name", ["免疫球蛋白IgG", "总IgE", "IgA", "CMV IgG/IgM"])
    def test_no_single_antibody_class(self, name):
        assert antibody_class(name) == ("", "")

    @pytest.mark.parametrize("printed, folded", [
        ("EBV-lgM", "EBV-IgM"), ("风疹lgG抗体", "风疹IgG抗体"), ("lgE", "IgE"), ("lgG4", "IgG4"),
        ("algae", "algae"), ("mlgG", "mlgG"),
    ])
    def test_ocr_lowercase_l_for_capital_i(self, printed, folded):
        assert fold_ocr_immunoglobulin(printed) == folded

    def test_an_ocr_class_reads_as_the_class(self):
        assert resolve("EB病毒-lgM").loinc == resolve("EB病毒-IgM").loinc != ""

    @pytest.mark.parametrize("name", ["脑脊液IgG", "脑脊液 IgM", "唾液IgA", "serum IgM"])
    def test_a_specimen_and_a_class_is_not_an_antibody(self, name):
        # `脑脊液IgG` answered a Borrelia IgG antibody index: every CSF code
        # lists the fluid among its related names.
        assert antibody_class(name) == ("", "")
        assert "borrelia" not in component(resolve(name).loinc)

    @pytest.mark.parametrize("name, expected", [
        # LOINC's own names, where the class is the analyte or its carrier.
        ("IgA 抗体", "44584-1"),
        ("IgE 抗体", "51651-8"),
        ("精子 IgG 结合位置", "43287-2"),
        ("Spermatozoa IgG Ab/Spermatozoa in Serum by Immunobead", "47006-2"),
    ])
    def test_a_code_that_names_the_class_keeps_it(self, name, expected):
        assert resolve(name).loinc == expected

    @pytest.mark.parametrize("name", ["查菲埃立克体 IgG", "查菲埃立克体 IgG 抗体"])
    def test_never_a_class_combined_with_a_plus(self, name):
        # `ehrlichia chaffeensis ab.igg+igm` names two classes.
        found = component(resolve(name).loinc)
        assert found.endswith(".igg") and "+" not in found

    @pytest.mark.parametrize("name", ["血小板IgG抗体", "血小板 IgG 抗体", "中性粒细胞 IgM 抗体"])
    def test_a_drug_induced_antibody_needs_the_drug_named(self, name):
        # LOINC codes a drug-dependent platelet antibody per drug, and the
        # rank put warfarin's first.
        found = component(resolve(name).loinc)
        assert found and "induced" not in found


class TestBracketedRole:
    """`CMV-Ab` already refused to answer through `CMV` alone (#322); the
    bracket shape did not, so `甲型流感病毒(抗体)` answered the influenza A RNA
    code and `CMV(Ab)` a DNA load."""

    @pytest.mark.parametrize("name, expected", [
        ("甲型流感病毒(抗体)", "22096-2"),   # the role joined back is a real name
        ("甲型流感病毒抗体", "22096-2"),
        ("CMV(Ab)", ""),                  # no code of that role: uncoded, not a DNA load
        ("乙肝病毒(抗原)", ""),             # it answered the core ANTIBODY
        ("HBsAg(抗原)", "5196-1"),          # the role agrees, so it still answers
    ])
    def test_a_bracketed_role_holds_the_answer_to_that_role(self, name, expected):
        assert code(name, "阴性") == expected

    def test_all_caps_initials_in_a_bracket_are_not_a_role(self):
        assert code("阴离子间隙（AG）", "12", "mmol/L") == "10466-1"
        assert code("陰離子間隙（AG）", "12", "mmol/L") == "10466-1"

    @pytest.mark.parametrize("name", ["阴离子间隙(Ag)", "阴离子间隙（ＡＧ）"])
    def test_the_anion_gap_s_initials_are_not_a_role_in_any_case_or_width(self, name):
        """`name_key` folds case and width, so these share the decision of
        `阴离子间隙（AG）`, and the mixed case asked where that answered."""
        assert code(name, "12", "mmol/L") == "10466-1"

    @pytest.mark.parametrize("standard, variant", [
        # Every all-caps pair was taken for initials: `CMV(AB)` answered the
        # DNA load 30246-3 and `HBs(AG)` the surface ANTIBODY 22322-2.
        ("CMV(Ab)", "CMV(AB)"),
        ("HBs(Ag)", "HBs(AG)"),
        # Only the simplified role word was read: `抗體` answered the RNA codes.
        ("HCV(抗体)", "HCV(抗體)"),
        ("甲型流感病毒（抗体）", "甲型流感病毒（抗體）"),
        # Width and the spaces of a Chinese word, which `name_key` folds
        # away too, so both spellings share one coding decision: `CMV（ＡＢ）`
        # answered the DNA load, `HBs（ＡＧ）` the surface antibody, and
        # `抗 體` the RNA codes.
        ("CMV(AB)", "CMV（ＡＢ）"),
        ("HBs(AG)", "HBs（ＡＧ）"),
        ("HCV(抗體)", "HCV(抗 體)"),
        ("甲型流感病毒（抗體）", "甲型流感病毒（抗 體）"),
    ])
    def test_a_role_in_capitals_or_traditional_script_is_the_same_role(self, standard, variant):
        assert code(variant, "阴性") == code(standard, "阴性")
        assert code(variant, "阴性") not in {"30246-3", "22322-2", "11259-9", "34487-9"}


class TestAllergen:
    """A bare allergen names a food or a pollen; the index posts every test of
    it. Cell-response assays drawn as whole blood rode the everyday-specimen
    bonus (`豚草` answered a histamine release test), and the IgE unit a
    report printed did not reach the choice between IgE and IgG."""

    @pytest.mark.parametrize("name", ["豚草", "牛肉", "屋尘", "白色念珠菌"])
    def test_a_cell_response_assay_is_not_the_default(self, name):
        found = component(resolve(name).loinc)
        assert "basophil bound" not in found and not found.startswith("lymphocyte proliferation")

    @pytest.mark.parametrize("name, value, unit", [
        ("牛奶", "0.5", "kU/L"), ("牛肉", "0.1", "IU/mL"), ("鸡蛋白", "1.2", "IU/mL"), ("羊肉", "0.1", "IU/mL"),
    ])
    def test_an_ige_unit_answers_ige(self, name, value, unit):
        assert component(code(name, value, unit)).endswith("ab.ige")

    @pytest.mark.parametrize("unit", ["kUA/L", "KUA/L", "kU_A/L"])
    def test_the_immunocap_unit_is_kiu_per_litre(self, unit):
        assert normalize_unit(unit) == "k[IU]/L"

    @pytest.mark.parametrize("name, value", [("牛奶", "2.1"), ("屋尘螨", "0.35"), ("牛奶", "<0.10")])
    def test_an_immunocap_reading_answers_the_quantity(self, name, value):
        # Unknown, `kUA/L` skipped the unit gate and the IgE answer kept a
        # [Presence] code for a number.
        found = code(name, value, "kUA/L")
        assert component(found).endswith("ab.ige")
        assert get_resolver().variant_for_reading(found, value, "kUA/L").outcome != "unit-unrecognized"

    def test_a_food_igg_unit_keeps_igg(self):
        assert component(code("牛奶", "12", "U/mL")).endswith("ab.igg")

    @pytest.mark.parametrize("unit", ["ｋＵＡ／Ｌ", "ｋＵ／Ｌ", "ＩＵ／ｍＬ"])
    def test_a_full_width_ige_unit_answers_as_its_ascii_spelling(self, unit):
        # Both normalize to one unit and so share one decision id; the
        # full-width one answered cow milk IgG (107746-0).
        assert code("牛奶", "1.2", unit) == code("牛奶", "1.2", unicodedata.normalize("NFKC", unit))
        assert component(code("牛奶", "1.2", unit)).endswith("ab.ige")

    @pytest.mark.parametrize("unit", ["ＫＩＵ／Ｌ", "ｉｕ／ｍｌ", "KIU/L."])
    def test_an_ige_unit_the_engine_does_not_read_answers_as_its_folded_spelling(self, unit):
        # Unread, the unit is keyed by its folded letters, so `ＫＩＵ／Ｌ` and
        # `KIU/L` share one decision id; the fallback matched the letters as
        # printed, and the full-width one answered cow milk IgG (107746-0).
        folded = unicodedata.normalize("NFKC", unit).rstrip(".")
        assert code("牛奶", "1.2", unit) == code("牛奶", "1.2", folded)
        assert component(code("牛奶", "1.2", unit)).endswith("ab.ige")

    def test_an_organism_found_is_not_an_allergen_antibody(self):
        hit = resolve_reading("白色念珠菌", "检出")
        assert hit.loinc == "" and hit.rejected_code
        assert hit.reason_kind == "value_conflict"

    def test_the_reason_never_carries_the_value(self):
        # The reason becomes the evidence of a decision row every reading of
        # this name and unit shares, and erasing a record leaves it in place.
        hit = resolve_reading("白色念珠菌", "检出，样本标识 SYNTH-REVIEW-CANARY")
        assert hit.rejected_code and "SYNTH-REVIEW-CANARY" not in hit.rejected_reason

    @pytest.mark.parametrize("value", ["检出", "未检出", "not detected", "可见生长"])
    def test_the_reason_states_no_finding_either_way(self, value):
        # One decision row explains every reading of the name; it said an
        # organism was `reported found` for a `未检出` too.
        hit = resolve_reading("白色念珠菌", value)
        assert hit.rejected_code and hit.reason_kind == "value_conflict"
        assert hit.rejected_reason == resolve_reading("白色念珠菌", "检出").rejected_reason
        assert "found" not in hit.rejected_reason and "detected" not in hit.rejected_reason

    @pytest.mark.parametrize("printed, stored", [("kUA/L", "k[IU]/L"), ("IU/mL", "[IU]/mL"), ("kIU/L", "k[IU]/L")])
    def test_the_stored_ucum_spelling_answers_as_the_printed_one(self, printed, stored):
        # A recode reads the stored unit; a re-upload the printed one. They
        # share a decision id, so they must share the code.
        assert normalize_unit(printed) == stored
        assert code("牛奶", "1.2", stored) == code("牛奶", "1.2", printed)
        assert component(code("牛奶", "1.2", stored)).endswith("ab.ige")


class TestRefusalReason:
    """The coder chose the reason by which fields a refusal carried. A name
    LOINC has no code for (`HPV 81`) was asked about as ambiguous, and an
    organism found against an allergen code was called a unit conflict
    with no unit printed."""

    @staticmethod
    def coded(name, value, unit=""):
        from mirobody import standardize

        key = standardize.name_key(name)
        return standardize.code(name, name_key=key, local_key=f"{key}|{unit}", value_kind="nominal",
                                value_text=value, unit_text=unit, unit_ucum=unit, value_num=None)

    def test_a_measurement_loinc_has_no_code_for_is_closed(self):
        assert resolve_reading("HPV 81", "阴性").reason_kind == "uncoded"
        found = self.coded("HPV 81", "阴性")
        assert (found.outcome, found.reason) == ("refused", "engine:uncoded")

    def test_a_value_against_the_code_is_not_a_unit_conflict(self):
        found = self.coded("白色念珠菌", "检出")
        assert (found.outcome, found.reason) == ("needs-input", "value:conflict")


class TestValueKind:
    """A polarity word with its own mark (`Negative(-)`), a graded result
    (`弱阳性`) and a found/not-found word (`未见`) read as prose, so they
    placed no constraint on the scale of the code a name chose, while the
    bare `Negative` did."""

    @pytest.mark.parametrize("value, kind", [
        ("Negative(-)", "nom"), ("Positive(+)", "nom"), ("Negative-", "nom"), ("阴性（-）", "nom"),
        ("Negative(NEG)", "nom"), ("阳性(++)", "ord"), ("弱阳性", "ord"), ("±", "ord"),
        ("未见", "ord"), ("未检出", "ord"), ("检出", "ord"),
        ("Negative(0.427)", "nar"), ("未见异常", "nar"), ("淡黄色", "nar"),
    ])
    def test_classify(self, value, kind):
        assert classify_value(value) == kind

    def test_a_marked_negative_answers_a_presence_code(self):
        assert resolve_reading("乙型肝炎表面抗体", "Negative(-)").axes[1] == "Ord"

    def test_a_graded_positive_answers_an_ordinal_code(self):
        assert resolve_reading("抗核抗体", "弱阳性").axes[1] == "Ord"

    def test_none_seen_answers_presence_not_morphology(self):
        assert resolve_reading("尿红细胞(镜检)", "未见").loinc == "33051-4"


class TestGenericCasts:
    def test_casts_is_every_cast(self):
        # Its index key posts all 109 cast codes; the rank chose renal
        # tubular casts, one kind, for the count of all of them.
        assert resolve("管型").loinc == "9842-6"
        assert resolve("肾小管管型").loinc == "30079-8"

    def test_a_printed_field_wins(self):
        # Cut off before the index, the parenthesis lost to the row for
        # `尿管型` and the high-power count answered the low-power code.
        assert resolve("尿管型（高倍视野）").loinc == "9439-1"
