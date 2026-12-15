"""A reading whose name is also a complaint's keeps its LOINC code; a complaint does not.

`standardize_reading("Temperature", "36.8", "Cel")` answered no code: ICPC-3
files `temperature` under fever, and the complaint guard refused every name
`resolve_symptom` coded, value or not. `尿糖 5.6 mmol/L` and `尿糖 阴性` were
refused the same way, as glycosuria, while `resolve_reading` alone answered
8310-5, 15076-3 and 2349-9.

The guard stays, because what it caught is still there: the index matches a
complaint's words to some code (`Fever` reaches 85730-0, Fever in Mother;
`anxiety NOS` an MRSA culture of the nose, by `NOS`). A value alone does not
separate the two kinds of row, since `阳性` fits an ordinal code and `U/mL`
fits an antibody's. What does is the route: a curated row names 尿糖 as the
analyte, and the index merely shares the string `fever`.
"""

import json

import pytest

from mirobody.standardize.observation import decision, standardize_reading
from mirobody.kernel.resolver import resolve, resolve_reading
from mirobody.mcp.stdio import Server


def _code(name, value=None, unit=None):
    return ((standardize_reading(name, value, unit)["code"].get("coding") or [{}])[0]).get("code")


@pytest.mark.parametrize(("name", "value", "unit", "code"), [
    ("Temperature", "36.8", "Cel", "8310-5"),   # ICPC-3 AS03, fever
    ("temperature", "38.5", "℃", "8310-5"),
    ("尿糖", "5.6", "mmol/L", "15076-3"),        # ICPC-3 US50.01, glycosuria
    ("尿糖", "阴性", "", "2349-9"),
    ("尿糖", "+", "", "2349-9"),
    ("FIT", "阴性", "", "29771-3"),              # ICPC-3 NS06, a fit (seizure)
    ("FIT", "100", "ng/mL", "58453-2"),
])
def test_a_measured_reading_keeps_the_code_resolve_reading_gives(name, value, unit, code):
    assert resolve_reading(name, value, unit or None).loinc == code
    assert _code(name, value, unit) == code


@pytest.mark.parametrize(("name", "value", "unit"), [
    ("发烧", "38.5", "℃"),
    ("发烧", None, None),
    ("头痛", "5", None),
    ("头痛", None, None),
    ("咳嗽", "阳性", None),
    ("咳嗽", None, None),
    # Reached through the index's surface strings, each value fitting the code.
    ("Fever", "阳性", None),
    ("Shock", "5", "U/mL"),
    ("anxiety NOS", "阳性", None),
    ("恶心", "+", None),
    # The names above with no value, or one that measures nothing.
    ("Temperature", None, None),
    ("尿糖", None, None),
    ("FIT", None, None),
    ("Temperature", "见报告", None),
])
def test_a_complaint_stays_refused_with_or_without_a_value(name, value, unit):
    found = standardize_reading(name, value, unit)
    assert "coding" not in found["code"]
    assert "standardize_complaint" in decision(found)["rejectedReason"]


def test_only_a_curated_row_marks_the_route():
    assert resolve("尿糖").curated and resolve("Temperature").curated
    assert not resolve("Fever").curated and not resolve("body temperature").curated
    # A unit switches the code within the analyte; the name's route still holds.
    assert resolve_reading("尿糖", "5.6", "mmol/L").curated


def test_the_mcp_tool_codes_the_same_rows():
    rows = [
        {"name": "Temperature", "value": "36.8", "unit": "Cel"},
        {"name": "尿糖", "value": "阴性"},
        {"name": "发烧", "value": "38.5", "unit": "℃"},
    ]
    reply = Server().handle({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                             "params": {"name": "standardize_reading", "arguments": {"readings": rows}}})
    out = json.loads(reply["result"]["content"][0]["text"])
    codes = [(o["code"].get("coding") or [{}])[0].get("code") for o in out["observations"]]
    assert codes == ["8310-5", "2349-9", None]
    assert (out["coded"], out["of"]) == (2, 3)
