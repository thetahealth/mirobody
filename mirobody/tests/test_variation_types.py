"""How a printed name or unit varies, and what each kind of variation may change.

`docs/standardization.md` ("How a printed line varies") lists the kinds. Each
class below pins one: what the rule turns into a hit, and what it must leave
alone. A variation that changes only how a name is WRITTEN may be folded away;
one that says WHAT was measured (a specimen, a measure word) is never dropped,
only checked against the code it lands on. The cases are lines from
MedRepBench's Chinese lab reports, where each kind was measured.
"""

from __future__ import annotations

import pytest

from mirobody.kernel.resolver import resolve, resolve_reading
from mirobody.kernel.lexical import join_cjk_spaces, latin_greek_head, measure_synonyms, split_specimen_prefix, strip_report_marks
from mirobody.kernel.units import normalize_unit


def code(name: str, value: str | None = None, unit: str | None = None) -> str:
    hit = resolve_reading(name, value, unit)
    return hit.loinc if hit.method == "lexical" else ""


class TestPrintNoise:
    """A space a table cell or OCR put inside a word, a mark or a row number
    printed before it. Folded away: none of it is part of the name."""

    @pytest.mark.parametrize("printed, expected", [
        ("游离甲状 腺素", "14920-3"),
        ("乙肝病毒表面 抗原", "63557-3"),
        ("丙氨酸氨基转 移酶", "1742-6"),
    ])
    def test_a_space_inside_a_chinese_word(self, printed, expected):
        units = {"14920-3": "pmol/L", "63557-3": "IU/mL", "1742-6": "U/L"}
        assert code(printed, "1", units[expected]) == expected

    def test_a_space_between_chinese_and_latin_stays(self):
        assert join_cjk_spaces("血红蛋白 A1c") == "血红蛋白 A1c"

    @pytest.mark.parametrize("printed, expected", [
        ("★凝血酶时间", "3243-3"),
        ("*癌胚抗原", "2039-6"),
        ("☆乙肝表面抗原", "5196-1"),
        ("24.血小板压积(PCT)", "51637-7"),
        ("3★甲状腺素", "3026-2"),
    ])
    def test_a_leading_mark_or_row_number(self, printed, expected):
        assert resolve(printed).loinc == expected

    @pytest.mark.parametrize("name", ["25羟维生素D", "17-羟孕酮", "1,5-脱水葡萄糖醇"])
    def test_a_number_that_belongs_to_the_name_stays(self, name):
        assert strip_report_marks(name) == ""


class TestLatinForGreek:
    """`a-淀粉酶` for α-淀粉酶. Lower case, before a Chinese character only."""

    @pytest.mark.parametrize("printed, expected", [
        ("a-淀粉酶", "1798-8"),
        ("a-羟丁酸脱氢酶", "1677-4"),
        ("r-谷氨酰基转移酶", "2324-2"),
    ])
    def test_read_as_greek(self, printed, expected):
        assert resolve(printed).loinc == expected

    @pytest.mark.parametrize("name", ["A群链球菌", "AFP", "a1c"])
    def test_a_group_letter_or_an_abbreviation_is_not_greek(self, name):
        assert latin_greek_head(name) == ""


class TestMeasureWords:
    """The word for how a cell was counted. `比率` and `百分率` say fraction
    whatever the unit, so they are respelled, not dropped; `数目` is a count
    word, dropped like `计数`, and the unit then picks the code."""

    @pytest.mark.parametrize("printed, expected", [
        ("中性粒细胞比率", "26511-6"),
        ("淋巴细胞比率", "26478-8"),
        ("嗜酸细胞比率", "26450-7"),
        ("单核细胞百分率", "26485-3"),
    ])
    def test_a_fraction_word_answers_the_fraction_without_a_unit(self, printed, expected):
        assert resolve(printed).loinc == expected

    def test_a_count_word_and_its_unit(self):
        assert code("淋巴细胞数目", "4.88", "10^9/L") == "26474-7"
        assert code("血小板数目", "278", "10^9/L") == "26515-7"

    @pytest.mark.parametrize("name", ["凝血酶原时间比率", "大型血小板比率", "白球比率"])
    def test_ratio_after_a_non_cell_is_another_measurement(self, name):
        assert measure_synonyms(name) == []

    def test_large_platelet_ratio_is_its_own_code(self):
        assert resolve("大型血小板比率").loinc == "48386-7"


class TestSpecimenWords:
    """A specimen printed before the analyte is part of the measurement. The
    analyte is answered, then kept only in a code for that specimen."""

    @pytest.mark.parametrize("printed, unit, expected", [
        ("血清促甲状腺激素", "uIU/mL", "3016-3"),
        ("血清胰岛素", None, "20448-7"),
        ("serum glucose", None, "2345-7"),
        ("血清葡萄糖", None, "2345-7"),
        ("尿肌酐", "umol/L", "14683-7"),
        ("血浆凝血酶原时间测定(PT)", "s", "5902-2"),
    ])
    def test_the_code_is_in_the_printed_specimen(self, printed, unit, expected):
        assert code(printed, "1", unit) == expected

    @pytest.mark.parametrize("word", ["尿酸", "尿素", "尿素氮", "尿胆原", "尿酸(UA)", "尿素(UREA)"])
    def test_a_word_that_starts_with_urine_is_not_split(self, word):
        assert split_specimen_prefix(word) is None

    def test_urea_and_urate_stay_in_serum(self):
        assert code("尿酸(UA)", "300", "umol/L") == "14933-6"
        assert code("尿素(UREA)", "5", "mmol/L") == "22664-7"


class TestVocabulary:
    """Names the index does not carry: one reviewed row each in
    resolver_overrides.tsv, whose target is the code's own long name."""

    @pytest.mark.parametrize("printed, expected", [
        ("癌胚抗原", "2039-6"),
        ("胆碱脂酶", "2098-2"),
        ("红细胞分布宽度标准差", "115742-9"),
        ("糖类抗原CA15-3", "6875-9"),
        ("中性细胞比率", "26511-6"),
        ("嗜酸性粒绝对值", "26449-9"),
    ])
    def test_a_row_reaches_the_code(self, printed, expected):
        units = {"26449-9": "10*9/L"}
        assert code(printed, "1" if expected in units else None, units.get(expected)) == expected


class TestUnitSpelling:
    """A unit the tables know, written another way. A repair is kept only when
    the repaired string parses, so it never changes a unit that already did."""

    @pytest.mark.parametrize("printed, expected", [
        ("mmol/1", "mmol/L"),
        ("g/1", "g/L"),
        ("mlU/ml", "m[IU]/mL"),
        ("ulU/mL", "u[IU]/mL"),
        ("X10^9/L", "10*9/L"),
        ("E+9/L", "10*9/L"),
        ("S", "s"),
        ("Pg", "pg"),
        ("KU/L", "kU/L"),
        ("/LP", "/[LPF]"),
        ("个/LPF", "/[LPF]"),
    ])
    def test_repaired(self, printed, expected):
        assert normalize_unit(printed) == expected

    @pytest.mark.parametrize("printed", ["copies/1", "S/CO", "COI", "Ratio"])
    def test_not_guessed(self, printed):
        assert normalize_unit(printed) is None

    @pytest.mark.parametrize("printed", ["mmol/L", "mS/cm", "10^9/L", "U/L"])
    def test_a_unit_that_parsed_is_unchanged(self, printed):
        from mirobody.kernel.units.normalize import _clean, _resolve_strict

        assert normalize_unit(printed) == _resolve_strict(_clean(printed))
