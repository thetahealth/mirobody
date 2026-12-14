"""The unit a coded series is read in, and the unit a reader sees (#390):
`standardize.unit_spec`, and how `collect.query` reads by it.

A coded series used to be read in whichever unit its person's reports printed
most often (`units.pick_display_unit`). The reference unit is now the
vocabulary's, the same for every person, and the display unit follows the
reader's language."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import pytest

from mirobody import standardize
from mirobody.kernel import units
from mirobody.standardize import unit_spec
from mirobody.standardize.code import axes_for

# --- the issue's "done when" ------------------------------------------------

DONE_WHEN = [
    # code, what it is, zh-CN shows, en-US shows
    ("2345-7", "glucose", "mmol/L", "mg/dL"),
    ("2160-0", "creatinine", "umol/L", "mg/dL"),
    ("718-7", "hemoglobin", "g/L", "g/dL"),
    ("29463-7", "body weight", "kg", "[lb_av]"),
]


@pytest.mark.parametrize(("code", "name", "zh", "en"), DONE_WHEN, ids=[d[1] for d in DONE_WHEN])
def test_a_chinese_and_an_english_reader_see_their_own_units(code, name, zh, en):
    assert standardize.display_unit(code, standardize.unit_profile("zh-CN")).unit == zh
    assert standardize.display_unit(code, standardize.unit_profile("en-US")).unit == en


@pytest.mark.parametrize("code", ["2345-7", "14749-6", "41653-7", "32016-8", "2160-0", "14682-9"])
def test_every_member_of_a_series_has_the_series_reference_unit(code):
    """Mass and moles twins and every method are one series, and one series has
    one reference unit, whichever member a reading was coded with."""
    reference = standardize.reference_unit(code)
    assert reference is not None
    for member in standardize.series_members(code):
        assert standardize.reference_unit(member) == reference


def test_a_substance_display_is_named_by_the_moles_code():
    shown = standardize.display_unit("2345-7", standardize.PROFILE_SI)
    assert (shown.unit, shown.code) == ("mmol/L", "14749-6")
    assert "[Moles/volume]" in shown.display


@pytest.mark.parametrize(("language", "profile"), [
    ("zh-CN", "si"), ("zh", "si"), ("zh-Hans-CN", "si"), ("zh-TW", "metric"), ("zh-Hant", "metric"),
    ("en", "us"), ("en-US", "us"), ("", "us"), ("en-GB", "si"), ("ru", "si"), ("ru-RU", "si"),
    ("ja", "metric"), ("ja-JP", "metric"), ("de", "metric"),
])
def test_a_request_language_picks_a_profile(language, profile):
    assert standardize.unit_profile(language) == profile


@pytest.mark.parametrize(("code", "profile", "unit"), [
    # ECG intervals: s in LOINC, ms on every ECG report, for every human reader.
    ("8634-8", "us", "ms"), ("8625-6", "si", "ms"), ("8634-8", "reference", "s"),
    # Proteins SI reports print per litre in grams, not 12,000 mg/L.
    ("2465-3", "si", "g/L"), ("4485-9", "si", "g/L"), ("2064-4", "si", "g/L"),
    # Bilirubin in body fluid: LOINC's moles example is mmol/L, reports print umol/L.
    ("1974-5", "si", "umol/L"), ("1975-2", "si", "umol/L"),
    # Every cholesterol fraction prints mmol/L.
    ("43396-1", "si", "mmol/L"), ("2085-9", "si", "mmol/L"),
    # Cell counts per litre.
    ("6690-2", "si", "10*9/L"), ("789-8", "si", "10*12/L"),
    # A distance walked is metres for a metric reader, a height centimetres.
    ("103208-5", "metric", "m"), ("8302-2", "metric", "cm"), ("8302-2", "us", "[in_us]"),
    # A protein with no molar mass stays a mass: ferritin keeps ng/mL.
    ("2276-4", "si", "ng/mL"),
    # The estimated average glucose an HbA1c corresponds to is a glucose.
    ("27353-2", "si", "mmol/L"),
])
def test_the_display_table(code, profile, unit):
    assert standardize.display_unit(code, profile).unit == unit


def _commonly_ordered() -> list[str]:
    """Every ranked code in the top 2,000 that the bundle holds as quantitative."""
    out = []
    for code, rank in unit_spec._ranks().items():
        found = axes_for(code)
        if rank <= 2000 and found is not None and found[0].scale == "Qn":
            out.append(code)
    return out


def test_the_spec_gate_over_every_commonly_ordered_series():
    """#390's gate: every reference unit is one `units` reads, and every
    profile's display unit converts from it with the reference's own code, so
    no display can leave a series' readings out by construction."""
    codes = _commonly_ordered()
    assert len(codes) > 1000
    decided = 0
    for code in codes:
        reference = standardize.reference_unit(code)
        if reference is None:
            continue
        decided += 1
        assert unit_spec._readable(reference.unit), (code, reference)
        assert reference.code in standardize.series_members(code)
        for profile in standardize.PROFILES:
            shown = standardize.display_unit(code, profile)
            assert shown.code in standardize.series_members(code), (code, profile, shown)
            assert units.convert_value(1.0, reference.unit, shown.unit, loinc_code=reference.code) is not None, (
                code, profile, reference, shown)
    assert decided > 0.9 * len(codes)


def test_the_rank_table_names_only_codes_the_bundle_holds_in_rank_order():
    ranks = unit_spec._ranks()
    assert len(ranks) > 10000
    assert all(axes_for(code) is not None for code in list(ranks)[:: max(1, len(ranks) // 500)])
    assert list(ranks.values()) == sorted(ranks.values())


@pytest.mark.parametrize(("ucum", "label"), [
    ("10*9/L", "10^9/L"), ("[lb_av]", "lb"), ("mm[Hg]", "mmHg"), ("m[IU]/L", "mIU/L"),
    ("mg/(24.h)", "mg/24h"), ("Cel", "°C"), ("umol/L", "umol/L"), ("{beats}/min", "beats/min"),
])
def test_a_unit_label_is_what_a_report_prints(ucum, label):
    assert standardize.unit_label(ucum) == label


# --- the read path ----------------------------------------------------------


def _group(unit, n, day, loinc, label=None):
    return {"unit_ucum": unit, "n": n, "latest": datetime(2026, 1, day, tzinfo=UTC), "label": label or unit,
            "code_system": standardize.LOINC_SYSTEM, "code": loinc, "display": "", "loinc": loinc,
            "device_only": False}


def test_one_more_reading_no_longer_turns_a_whole_history():
    """The frequency rule's failure: two glucose readings in each unit tied,
    the newest won, and one more mmol/L reading switched every view."""
    from mirobody.collect.query import _series_unit

    before = [_group("mg/dL", 2, 1, "2345-7"), _group("mmol/L", 2, 2, "14749-6")]
    after = [_group("mg/dL", 2, 1, "2345-7"), _group("mmol/L", 3, 3, "14749-6")]
    for groups in (before, after):
        assert (_series_unit(groups, "us").ucum, _series_unit(groups, "us").code) == ("mg/dL", "2345-7")
        assert (_series_unit(groups, "si").ucum, _series_unit(groups, "si").code) == ("mmol/L", "14749-6")


def test_a_series_none_of_whose_readings_convert_falls_back_to_the_persons_unit():
    """Albumin by moles has no molar mass to reach g/dL by: reading it in g/dL
    would leave every one of this person's readings out of every statistic."""
    from mirobody.collect.query import _series_unit

    su = _series_unit([_group("umol/L", 3, 1, "1751-7")], "us")
    assert su.ucum == "umol/L" and su.ratios == {"umol/L": (1, 1, 0.0)}


def test_a_printed_unit_converts_through_an_exact_fraction():
    from mirobody.collect.query import _apply, _line

    line = _line("ms", "h")
    assert line == (1, 3_600_000, 0.0)
    assert _apply(line, 25_200_000.0) == 7.0        # not 6.999999999999999
    glucose = _line("mg/dL", "mmol/L", "2345-7")
    assert glucose[:2] == (125, 2252)               # 10 / 180.16
    assert _apply(_line("[degF]", "Cel"), 98.6) == pytest.approx(37.0)


def test_the_label_is_the_persons_spelling_or_the_reports():
    from mirobody.collect.query import _series_unit

    printed = _series_unit([_group("10*9/L", 1, 1, "6690-2", label="×10⁹/L")], "si")
    assert (printed.ucum, printed.label) == ("10*9/L", "×10⁹/L")
    converted = _series_unit([_group("10*3/uL", 1, 1, "6690-2", label="K/uL")], "si")
    assert (converted.ucum, converted.label) == ("10*9/L", "10^9/L")


def test_the_request_decides_the_profile():
    from mirobody.collect.query import unit_profile
    from mirobody.kernel.req_ctx import scoped_req_ctx, set_req_ctx

    assert unit_profile() == "us"
    with set_req_ctx({"language": "zh-CN"}):
        assert unit_profile() == "si"
        with scoped_req_ctx(unit_profile=standardize.PROFILE_REFERENCE):
            assert unit_profile() == "reference"
        assert unit_profile() == "si"


def test_an_mcp_tool_reads_the_reference_unit_whatever_language_its_client_sends(monkeypatch):
    """An MCP client is software; it gets each series in its reference unit."""
    pytest.importorskip("mcp")
    import json

    import mirobody.mcp.service as service_module
    from mirobody.collect.query import unit_profile
    from mirobody.tests.test_security_gates import _mcp_request
    from mirobody.kernel.req_ctx import set_req_ctx

    async def bearer_subject(payload, *, mcp_resource="", decode=None):
        return int(payload["sub"])

    class Validator:
        def verify_token(self, token):
            return {"sub": "222"}, None

    monkeypatch.setattr(service_module, "bearer_subject", bearer_subject)
    monkeypatch.setattr(service_module, "get_jwt_token", lambda request: request.headers.get("authorization", ""))
    svc = service_module.McpService(token_validator=Validator(), name="t", version="0")

    async def no_gate(user_id):
        return set()

    async def profile(user_info, **_):
        return {"success": True, "data": {"profile": unit_profile()}}

    svc._data_gated_tools = no_gate
    svc._callable = {"profile": {"auth": True, "instance": profile, "parameters": {"user_info": None}}}
    request = _mcp_request({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "profile"}})
    with set_req_ctx({"language": "zh-CN"}):
        answer = json.loads(asyncio.run(svc.mcp_handler(request)).body)
    assert answer["result"]["structuredContent"] == {"profile": "reference"}
