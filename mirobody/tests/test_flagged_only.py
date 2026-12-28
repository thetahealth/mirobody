"""One call answers which of a person's results are out of range.

It took a catalogue, then `view="latest"` with every name, then a table the
model filtered by `flag` itself; with a small model the question took 4 to 11
rounds, and one answer listed a reading that sat inside its own range (#480).
The tool's docstring also said not to use it for "reference ranges", so a model
opened the original files for the range already printed in `ref`. The SQL is
exercised by the Postgres suite (`test_postgres_regressions.py`).
"""

from __future__ import annotations

from unittest.mock import Mock

import pytest

from mirobody.kernel import query


@pytest.mark.parametrize("view", ["raw", "latest"])
def test_the_flag_filter_needs_no_names(view):
    request = query.parse_request({"flagged_only": True, "view": view})
    assert request.flagged and not request.flag_unapplied and not request.view_unapplied
    assert request.method == query.DISPATCH[view]


def test_without_the_filter_nothing_selected_is_still_the_catalogue():
    for args in ({}, {"view": "latest"}, {"view": "latest", "flagged_only": False}):
        assert query.parse_request(args).method == "catalog", args


@pytest.mark.parametrize("view", [v for v in query.VIEWS if v not in query.FLAG_VIEWS])
def test_a_view_that_combines_readings_does_not_take_the_filter(view):
    named = query.parse_request({"indicators": ["LDL"], "view": view, "flagged_only": True})
    assert named.flag_unapplied and not named.flagged and named.method == query.DISPATCH[view]
    assert query.parse_request({"view": view, "flagged_only": True}).method == "catalog"


@pytest.mark.parametrize("value,expected", [
    (True, True), ("true", True), ("True", True), (False, False), ("false", False), ("", False), (None, False),
])
def test_a_yes_or_no_as_models_write_it(value, expected):
    assert query.parse_request({"flagged_only": value}).flagged_only is expected


@pytest.mark.parametrize("bad", ["yes", "high", 2, [], ["true"]])
def test_anything_else_is_refused(bad):
    """Read by truthiness, `"no"` would have turned the filter on."""
    assert [p.parameter for p in query.validate_request({"flagged_only": bad})] == ["flagged_only"]


def test_the_model_is_told_where_the_printed_range_is():
    pytest.importorskip("dotenv")
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService

    text = " ".join((HealthIndicatorsService.query_health_indicators.__doc__ or "").split())
    assert "or reference ranges" not in text
    assert "medical knowledge, such as typical reference values" in text
    assert "`ref` is the reference range its own report printed" in text
    assert "flagged_only=true" in text
    assert query.TOOL_SCHEMA["properties"]["flagged_only"]["type"] == "boolean"


def _reading(name="LDL cholesterol", **over):
    return {"indicator": name, "series": name, "system": "", "code": "", "time": "2026-01-05", "date": "2026-01-05",
            "value": "4.2", "unit": "mmol/L", "ref": "<3.4", "flag": "high", "day_known": True,
            "provenance": "measured", **over}


def _service(**answers):
    pytest.importorskip("dotenv")
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService

    hq = Mock()
    hq.tz.return_value = "UTC"
    hq.on_read.return_value = None
    for leaf in ("catalog", "readings", "latest", "stats", "buckets"):
        getattr(hq, leaf).return_value = answers.get(leaf, [])
    return hq, HealthIndicatorsService(hq, outside_note=False)


async def test_one_call_reads_the_whole_record():
    hq, service = _service(latest=[_reading()])
    envelope = await service.envelope({"user_id": "1"}, view="latest", flagged_only=True)
    assert hq.latest.call_args.kwargs == {"flagged_only": True}
    hq.catalog.assert_not_called()
    assert [r["indicator"] for r in envelope.data] == ["LDL cholesterol"] and envelope.meta.view == "latest"
    notes = " ".join(envelope.assumptions)
    assert "do not call it normal" in notes
    # An indicator left out of this answer is recorded; it is only not flagged.
    assert "never recorded" not in notes and "was not applied" not in notes


async def test_a_call_without_the_filter_reaches_the_store_as_before():
    """A store written before the filter existed still answers."""
    hq, service = _service(readings=[_reading(total=1)], latest=[_reading()])
    await service.envelope({"user_id": "1"}, indicators=["LDL"])
    await service.envelope({"user_id": "1"}, indicators=["LDL"], view="latest")
    assert set(hq.readings.call_args.kwargs) == {"limit"} and hq.latest.call_args.kwargs == {}


async def test_nothing_flagged_is_an_answer_not_a_selection_that_matched_nothing():
    stats = [{"indicator": "LDL cholesterol", "series": "s", "count": 3, "avg": 2.0,
              "first_date": "2025-01-01", "last_date": "2026-01-05"}]
    hq, service = _service(stats=stats)
    envelope = await service.envelope({"user_id": "1"}, indicators=["LDL"], flagged_only=True)
    assert envelope.data == [] and envelope.meta.view == "raw" and envelope.status == "ok"
    assert "0 readings have a flag among LDL cholesterol (3 from 2025-01-01 to 2026-01-05)" in envelope.assumptions
    assert not any("no indicator matched" in a for a in envelope.assumptions) and envelope.next_steps == ()
    hq.catalog.assert_not_called()


async def test_nothing_flagged_in_the_whole_record_counts_what_was_read():
    symptom = {"indicator": "Headache", "series": "h", "first_date": "2026-01-01", "last_date": "2026-01-01",
               "total": 3, "provenance": "reported"}
    lab = {"indicator": "LDL", "series": "l", "first_date": "2026-01-01", "last_date": "2026-01-01", "total": 3}
    _, service = _service(catalog=[symptom, lab, {**lab, "series": "m"}])
    envelope = await service.envelope({"user_id": "1"}, view="latest", flagged_only=True)
    assert envelope.data == [] and envelope.meta.catalog_total == 0
    assert "0 most recent readings have a flag among the 2 measured indicator(s) on file" in envelope.assumptions


async def test_a_window_with_nothing_in_it_is_not_reported_as_nothing_flagged():
    lab = {"indicator": "LDL", "series": "l", "first_date": "2025-01-01", "last_date": "2025-06-01", "total": 1}
    hq, service = _service()
    hq.catalog.side_effect = lambda subject_id, window, **_: [] if window else [lab]
    envelope = await service.envelope({"user_id": "1"}, view="latest", flagged_only=True,
                                      start="2026-01-01", end="2026-01-31")
    notes = " ".join(envelope.assumptions)
    assert [r["indicator"] for r in envelope.data] == ["LDL"]
    assert "nothing was recorded between 2026-01-01 and 2026-01-31" in notes
    assert "records span 2025-01-01 .. 2025-06-01" in notes
    assert "have a flag" not in notes and "no indicator matched" not in notes


async def test_terms_that_match_nothing_still_answer_with_the_catalogue():
    lab = {"indicator": "LDL", "series": "l", "first_date": "2025-01-01", "last_date": "2025-06-01", "total": 1}
    _, service = _service(catalog=[lab])
    envelope = await service.envelope({"user_id": "1"}, keywords=["zzz"], view="latest", flagged_only=True)
    assert [r["indicator"] for r in envelope.data] == ["LDL"]
    assert any("no indicator matched those terms" in a for a in envelope.assumptions)


async def test_the_filter_on_another_view_is_said_not_dropped():
    stats = [{"indicator": "LDL", "series": "l", "count": 3, "avg": 2.0, "first_date": "2025-01-01",
              "last_date": "2026-01-05"}]
    hq, service = _service(stats=stats)
    envelope = await service.envelope({"user_id": "1"}, indicators=["LDL"], view="stats", flagged_only=True)
    assert hq.stats.call_args.kwargs == {} and envelope.data
    assert any(a.startswith("flagged_only was not applied: view=stats") for a in envelope.assumptions)


async def test_a_cut_flagged_answer_offers_no_view_that_drops_the_filter():
    _, service = _service(readings=[_reading(time="2026-01-05 08:30:00", total=9)])
    envelope = await service.envelope({"user_id": "1"}, flagged_only=True)
    assert envelope.meta.truncated and "flagged readings per indicator" in envelope.meta.cut
    assert "end=2026-01-05T08:29" in envelope.meta.cut and "view=" not in envelope.meta.cut
    assert envelope.next_steps == ("narrow_window",)
