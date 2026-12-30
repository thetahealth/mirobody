"""A keyword finds the names that hold its words, not its letters."""

from __future__ import annotations

import re

import pytest

from mirobody.kernel.metrics import METRICS
from mirobody.kernel.query import rank_catalog


@pytest.mark.parametrize(
    ("keyword", "finds", "leaves"),
    [
        ("heart rate", ["Heart rate", "heartRates", "restingHeartRates", "respiratoryRate"],
         ["Urate", "Urate [Mass/volume] in Serum or Plasma", "URATE", "carbohydrates", "Barbiturates, Urine"]),
        ("heart rates", ["Heart rate"], ["carbohydrates"]),
        # The bridge turns a Chinese keyword into English words: the same rule.
        ("心率", ["心率", "静息心率", "heartRates"], ["Urate", "尿酸"]),
        ("体重", ["体重", "bodyWeights"], ["Hepatitis B virus surface antibody"]),
        ("谷草转氨酶", ["AST", "谷草转氨酶(AST)"], ["FastingBloodGlucose", "Diastolic blood pressure"]),
        ("albumin creatinine ratio", ["Albumin/Creatinine ratio"], ["sleepDuration"]),
        ("25-hydroxyvitamin D", ["25-hydroxyvitamin D3"], ["CA125"]),
        ("BP", ["SBP", "24hSBP", "avgSBP", "dSBP"], ["IGFBP", "arrhythmiaAfibPercentage", "sbp", "SBPavg"]),
    ],
)
def test_a_keyword_does_not_match_letters_inside_another_word(keyword, finds, leaves):
    assert set(rank_catalog(keyword, [*finds, *leaves], limit=50)) == set(finds)


@pytest.mark.parametrize(
    ("keyword", "name"),
    [
        ("calories", "activeCalories"), ("calories", "activecalories"), ("heart rate", "heartrate"),
        ("temp", "bodyTemperature"), ("HR", "HRV"), ("cholesterol", "LDLCholesterol"), ("peptide", "cPeptideSerPlas"),
        ("albumin", "Microalbumin, Urine"), ("virus", "cytomegalovirusDNASerPlas"), ("sleep", "timeAsleep"),
        # Printed abbreviations, with the letters a lab or a cuff puts in front.
        ("BP", "SBP"), ("血压", "DBP"), ("TSH", "HTSH"), ("PSA", "TPSA"), ("GFR", "eGFR"),
        ("A1C", "HBA1C"), ("T3", "FT3"), ("CA 19-9", "CA199"), ("尿酸", "血尿酸(UA)"), ("血糖", "空腹血糖"),
    ],
)
def test_a_keyword_still_finds_a_name_that_runs_words_together(keyword, name):
    assert rank_catalog(keyword, [name]) == (name,)


def test_heart_rate_over_the_whole_device_catalogue():
    """No `urate`, no `carbohydrates`, no `poaPratensis` (a grass)."""
    found = rank_catalog("heart rate", list(METRICS), limit=len(METRICS))
    assert {"heartRates", "restingHeartRates", "respiratoryRates"} <= set(found)
    assert [n for n in found if not re.search("[Hh]eart|Rate", n)] == []
