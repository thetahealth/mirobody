import json
import logging
from pathlib import Path
from typing import Any

import pytest

from mirobody.kernel import decoders
from mirobody.testing.samples import check_case

_DAILIES_SAMPLE = Path(__file__).resolve().parents[1] / "kernel/decoders/samples/garmin/dailies.json"


@pytest.fixture
def dailies_case() -> dict[str, Any]:
    return json.loads(_DAILIES_SAMPLE.read_text(encoding="utf-8"))


def test_garmin_dailies_map_uses_summary_start(dailies_case: dict[str, Any]) -> None:
    assert check_case("garmin", dailies_case, decoders.decode) == []


def test_garmin_dailies_warns_once_for_wrong_series_shape(
    dailies_case: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    dailies_case["input"]["timeOffsetHeartRateSamples"] = []
    with caplog.at_level(logging.WARNING, logger="mirobody.kernel.decoders.garmin"):
        _check_daily_scalars(dailies_case)
    assert caplog.record_tuples == [
        ("mirobody.kernel.decoders.garmin", logging.WARNING, "Garmin series fields with unexpected shape: 1")
    ]


def test_garmin_dailies_without_summary_start_keeps_scalars(dailies_case: dict[str, Any]) -> None:
    del dailies_case["input"]["startTimeInSeconds"]
    _check_daily_scalars(dailies_case)


def _check_daily_scalars(case: dict[str, Any]) -> None:
    case["expected"] = {
        "count": 13,
        "values": case["expected"]["values"],
        "absent": ["heartRates"],
        "start_ms": {"dailySteps": 1780243200000},
    }
    assert check_case("garmin", case, decoders.decode) == []
