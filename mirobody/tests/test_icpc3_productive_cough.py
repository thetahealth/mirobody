"""A cough that brings up phlegm is a cough; phlegm on its own is a sputum problem.

ICPC-3 draws the line: RS15 excludes "cough with sputum RS07" and RS07
includes "moist cough".
"""

import pytest

from mirobody.standardize.icpc3 import resolve_symptom


@pytest.mark.parametrize("phrase", ["咳嗽", "咳痰", "coughing up phlegm"])
def test_a_cough_with_sputum_is_a_cough(phrase):
    assert resolve_symptom(phrase).code == "RS07"


@pytest.mark.parametrize("phrase", ["痰多", "phlegm"])
def test_sputum_without_a_cough_stays_a_sputum_problem(phrase):
    assert resolve_symptom(phrase).code == "RS15"
