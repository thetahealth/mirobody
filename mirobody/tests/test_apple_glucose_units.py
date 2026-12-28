"""HealthKit writes glucose's molar mass inside the unit; the reading must survive it."""

import pytest

from mirobody.kernel.decoders import apple, apple_export

GLUCOSE = "HKQuantityTypeIdentifierBloodGlucose"
WHEN = "2026-12-01 08:00:00 +0800"


def _decode(value: str, unit: str) -> list[tuple[float, str]]:
    item = {"value": value, "unit": unit, "startDate": WHEN, "endDate": WHEN}
    return [(f.value_num, f.unit) for f in apple.decode(GLUCOSE, item, "UTC")]


@pytest.mark.parametrize("unit", [
    "mmol<180.1558800000541>/L",
    "mmol<180.15588000005408>/l",
])
def test_molar_mass_in_the_unit_reads_as_plain_mmol(unit):
    assert _decode("5.6", unit) == _decode("5.6", "mmol/L") == [(pytest.approx(100.89, abs=0.01), "mg/dL")]


def test_mass_unit_is_unchanged():
    assert _decode("101", "mg/dL") == [(101.0, "mg/dL")]


@pytest.mark.parametrize("unit", ["bogus<180.1558800000541>/L", "mmol<glucose>/L", "mmol<180.1558800000541>"])
def test_unknown_unit_is_still_skipped(unit):
    assert _decode("5.6", unit) == []


def test_export_record_with_the_escaped_unit(tmp_path):
    export = tmp_path / "export.xml"
    export.write_text(
        '<?xml version="1.0" encoding="UTF-8"?>\n<HealthData locale="en_GB">\n'
        f'<Record type="{GLUCOSE}" unit="mmol&lt;180.1558800000541&gt;/L" value="5.6" '
        f'startDate="{WHEN}" endDate="{WHEN}"/>\n</HealthData>\n',
        encoding="utf-8",
    )
    facts = [f for kind, item in apple_export.iter_items(export) for f in apple.decode(kind, item, "UTC")]
    assert [(f.metric_key, f.value_num) for f in facts] == [("bloodGlucoses", pytest.approx(100.89, abs=0.01))]
