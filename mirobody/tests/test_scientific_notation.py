"""A result printed as a number and a power of ten is stored as that number.

A viral load prints `1.811E4 IU/mL` or `2.61×10⁴`. The value parser ended the
number before the `E` and read the `E` left over as *Einheit*, so 18,110 was
stored as 1.811 and trended as a laboratory reading (2026-12-23). The rule is
`units.written_out`; these cases hold every reader of a value to it, and hold
each form that has no single reading to staying text.
"""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest

from mirobody import standardize, standardize_reading
from mirobody.kernel.units import normalize_unit, parse_value_unit

#: value and unit columns as printed -> the number stored, comparator, UCUM unit
READ = [
    ("1.811E4", "IU/mL", 18110.0, "", "[IU]/mL"),       # stored 1.811
    ("1.811E+04", "IU/mL", 18110.0, "", "[IU]/mL"),
    ("<2.00E+1", "IU/ml", 20.0, "<", "[IU]/mL"),        # stored 2.0
    ("1.811E4", "copies/ml", 18110.0, "", "/mL"),       # stored 1.811 `U`
    ("1.8e4", "IU/mL", 18000.0, "", "[IU]/mL"),         # stored as text
    ("1.811 E+04", "IU/mL", 18110.0, "", "[IU]/mL"),
    ("1.2E-3", "mmol/L", 0.0012, "", "mmol/L"),
    ("4.50E+00", "10^9/L", 4.5, "", "10*9/L"),
    ("1,8E4", "IU/mL", 18000.0, "", "[IU]/mL"),         # a decimal comma
    ("2.61*10^4", "copies/ml", 26100.0, "", "/mL"),     # text from here on
    ("2.61×10⁴", "IU/mL", 26100.0, "", "[IU]/mL"),
    ("2.61 x 10^6", "IU/mL", 2610000.0, "", "[IU]/mL"),
    ("2,61·10⁴", "IU/mL", 26100.0, "", "[IU]/mL"),
    ("<1.0×10**3", "IU/mL", 1000.0, "<", "[IU]/mL"),
    ("1.0×10⁻³", "", 0.001, "", ""),
    ("1.811E4 IU/mL", "", 18110.0, "", "[IU]/mL"),      # one cell for both
    ("2.61×10⁴ IU/mL", "", 26100.0, "", "[IU]/mL"),
    # A count unit keeps its own power, whichever column prints it.
    ("5.2×10^9/L", "", 5.2, "", "10*9/L"),
    ("5.2 E+9/L", "", 5.2, "", "10*9/L"),
    ("5.2", "E+9/L", 5.2, "", "10*9/L"),
    ("450", "10⁴/μL", 450.0, "", "10*4/uL"),
    ("450 10^4/uL", "", 450.0, "", "10*4/uL"),
    ("450 10E4/uL", "", 450.0, "", "10*4/uL"),          # stored 45010
    ("5.2×10^9", "/L", 5.2, "", "10*9/L"),              # one unit over two columns
    ("5.2×10^9/L", "/L", 5.2, "", "10*9/L"),            # stored 5.2 `/L`
    ("5.2E+9/L", "", 5.2, "", "10*9/L"),                # stored 5.2 `/L`
    ("5.2E+9/L", "10^9/L", 5.2, "", "10*9/L"),
    ("1.2E4/L", "", 12000.0, "", "/L"),                 # 10^4/L is no known unit; stored 1.2
    # A number format in a number column: the range beside it is 4000-10000.
    ("5.6E3", "/uL", 5600.0, "", "/uL"),                # stored 5.6
    ("1.811E+004", "IU/mL", 18110.0, "", "[IU]/mL"),    # as older Windows software prints it
]

#: No single reading, so no number: the text stays, and nothing is charted.
TEXT = [
    ("10E4", "IU/mL"),          # 10 x 10^4, or 10^4 as `10E9/L` writes it; stored 10
    ("2.61×10E4", "IU/mL"),
    ("2.61×104", "IU/mL"),      # a superscript the OCR lost, or 104
    ("1.811 E4", "IU/mL"),      # an exponent, or units (E) and a footnote; stored 1.811
    ("12,500E4", "IU/mL"),      # no one groups a mantissa: 12.5 or 12500
    ("1.8E400", "IU/mL"),
    ("4.5E9", "10^9/L"),        # the unit's power again, or 4.5e9 of them; stored 4.5
    ("1.2E3 K/uL", ""),
    ("2.61×10⁴", "10⁴/μL"),
    ("1.8E4-2.0E4", "IU/mL"),
    ("1.8E4 (4.26 log)", "IU/mL"),
    ("10E4/uL", ""),            # a unit and no number; stored 10
    ("约1.8E4", "IU/mL"),       # as 约18000 is; stored 1.8
    ("1.2E4/L", "10^3/uL"),     # two units; stored 1.2 of the second
    ("E4", "IU/mL"),            # the mantissa is missing; stored 4
    ("16 E6+E7 mRNA", ""),      # HPV genes; stored 16 U
    ("4e3c06f", "IU/mL"),       # an identifier
    ("087e2a2e143e.jpg", ""),
    ("0/1", ""),                # a genotype, not 0 per litre
]


async def _saved(monkeypatch, value: str, unit: str, ref: str = "", text: str = "") -> dict:
    """The row the file write path stores for one extracted reading."""
    pytest.importorskip("sqlalchemy")
    pytest.importorskip("openai")
    from mirobody.collect import observations
    from mirobody.collect.files.services import indicator_store

    ingest = AsyncMock(return_value=observations.Report())
    monkeypatch.setattr(observations, "ingest", ingest)
    monkeypatch.setattr(observations, "user_tz", AsyncMock(return_value="UTC"))
    await indicator_store.save_indicators_to_db(
        "synthetic-viral-load",
        [{"original_indicator": "HBV-DNA", "value": value, "unit": unit, "reference_range": ref,
          "detection_method": "laboratory"}],
        datetime(2026, 10, 1), "extracted", "synthetic-viral-load.txt", text=text)
    _, drafts, provenance = ingest.call_args.args
    return observations.prepare(drafts[0], provenance, "synthetic-viral-load", "UTC",
                                now=datetime(2026, 10, 14, tzinfo=UTC))


@pytest.mark.parametrize("value,unit,number,comparator,ucum", READ)
async def test_the_write_path_stores_the_number_with_its_power(monkeypatch, value, unit, number, comparator, ucum):
    row = await _saved(monkeypatch, value, unit)
    assert (row["value_kind"], row["value_num"], row["comparator"], row["unit_ucum"]) == (
        "quantity", number, comparator, ucum)
    assert row["value_text"] == value


@pytest.mark.parametrize("value,unit", TEXT)
async def test_a_power_with_two_readings_stays_text(monkeypatch, value, unit):
    row = await _saved(monkeypatch, value, unit)
    assert (row["value_kind"], row["value_num"]) == ("narrative", None)
    assert row["value_text"] == value


@pytest.mark.parametrize("value,unit,number,comparator,ucum", READ)
def test_every_reader_of_a_value_reads_one_number(value, unit, number, comparator, ucum):
    """The parser the store uses and the FHIR answer read one cell, and must
    not disagree about it."""
    parsed = standardize.parse_value(value, unit)
    assert (parsed.value_num, parsed.comparator, parsed.unit_ucum) == (number, comparator, ucum)

    quantity = standardize_reading("HBV-DNA", value, unit)["valueQuantity"]
    assert (quantity["value"], quantity.get("comparator", ""), quantity.get("code", "")) == (number, comparator, ucum)


@pytest.mark.parametrize("value,unit", TEXT)
def test_every_reader_of_a_value_refuses_the_same_ones(value, unit):
    assert standardize.parse_value(value, unit).value_num is None
    assert "valueQuantity" not in standardize_reading("HBV-DNA", value, unit)


def test_the_standardize_route_answers_the_number_it_stores():
    """`POST /api/standardize` stores through `parse_value` with `store=true`
    and answered from the two columns joined into one string."""
    pytest.importorskip("fastapi")
    pytest.importorskip("sqlalchemy")
    from mirobody.server.routers.records_router import _standardize

    for value, unit, number, _, ucum in READ:
        answer = _standardize("HBV-DNA", value, unit)
        assert (answer["parsed_value"], answer["unit_ucum"]) == (str(number), ucum or None), value
    for value, unit in TEXT:
        assert _standardize("HBV-DNA", value, unit)["parsed_value"] is None, value


@pytest.mark.parametrize("cell,tail", [("1.811E4 IU/mL", "IU/mL"), ("2.61×10⁴ IU/mL", "IU/mL"),
                                       ("5.2 E+9/L", "E+9/L"), ("5.2×10^9/L", "×10^9/L")])
def test_the_printed_unit_is_what_follows_the_power(cell, tail):
    assert standardize.parse_value(cell).unit_tail == tail


@pytest.mark.parametrize("printed,ucum", [
    ("E+9/L", "10*9/L"), ("10^9/L", "10*9/L"), ("10*9/L", "10*9/L"), ("10⁴/μL", "10*4/uL"), ("10E4/uL", "10*4/uL"),
    ("x10E3/uL", "10*3/uL"), ("E", "U"), ("E/L", "U/L"),
])
def test_a_power_in_a_unit_is_still_a_unit(printed, ucum):
    assert normalize_unit(printed) == ucum


def test_units_printed_as_einheiten_are_still_units():
    assert parse_value_unit("5 E") == parse_value_unit("5E")
    assert (parse_value_unit("5 E").value, parse_value_unit("5 E").unit) == (5.0, "U")


@pytest.mark.parametrize("ref,value,unit,bounds", [
    ("<1.0×10^3", "2.61×10⁴", "IU/mL", (None, 1000.0)),      # stored a bound of 1.0
    ("<1.0E+03", "2.61E4", "IU/mL", (None, 1000.0)),
    ("0-1.0×10³", "500", "copies/mL", (0.0, 1000.0)),        # stored 0 to 1.0
    ("1.0×10^3-1.0×10^5", "500", "IU/mL", (1000.0, 100000.0)),
    ("1.0-5.0E3", "500", "IU/mL", (1.0, 5000.0)),
    ("1.0×10^3-5000", "500", "IU/mL", (1000.0, 5000.0)),
    ("-1.0E1-1.0E1", "5", "mmol/L", (-10.0, 10.0)),
    # The power is the count unit's, in the range as in the value.
    ("4.0-10.0×10^9/L", "5.2", "10^9/L", (4.0, 10.0)),
    ("4.0-10.0×109/L", "5.2", "10^9/L", (4.0, 10.0)),
    ("4.0-10.0×10^9", "5.2", "10^9/L", (4.0, 10.0)),
    ("4.0-10.0×10^9", "5.2×10^9", "/L", (4.0, 10.0)),
    ("4.0×10^9-10.0×10^9/L", "5.2×10^9/L", "", (4.0, 10.0)),
    ("4.0E9-10.0E9/L", "5.2E9/L", "", (4.0, 10.0)),
    ("4.0-10.0×10^9", "5.2", "", (4.0, 10.0)),
    ("4.0-10.0×10^9/L", "5.2", "", (4.0, 10.0)),
    ("4.0-10.0×10^9", "5.2 10^9/L", "", (4.0, 10.0)),
    ("<10×10^9", "5.2", "10^9/L", (None, 10.0)),
    # The range's count unit is not the value's: the bounds are the value's.
    ("4.0-10.0×10^9/L", "5200", "/uL", (4000.0, 10000.0)),   # flagged 5200 high
    ("4.0E9-10.0E9/L", "5.2E9", "/L", (4e9, 1e10)),
    ("4.0-10.0×10^9/L", "5.2", "K/uL", (4.0, 10.0)),
    # One power after both ends of a range the value does not share, a lost
    # superscript, a power the unit repeats: no reading, so no bound.
    ("1.0-5.0×10^3", "3000", "copies/mL", (None, None)),
    ("1.0-5.0×10^3", "500 IU/mL", "", (None, None)),
    ("4.0-10.0×10^9", "5.2×10^9", "", (None, None)),
    ("4.0-10.0×10^6", "5.2", "10^9/L", (None, None)),
    ("1.0×10^3-5.0×10^9/L", "5.2", "10^9/L", (None, None)),
    ("<1.0×104", "500", "IU/mL", (None, None)),              # stored a bound of 1.0
    ("<2.61×10E4", "500", "IU/mL", (None, None)),
    ("<10E4", "500", "IU/mL", (None, None)),
    ("<1.2E3", "900", "K/uL", (None, None)),
])
def test_a_printed_range_is_read_on_the_scale_of_its_value(ref, value, unit, bounds):
    """With the value's power read and the range's not, 500 IU/mL beside
    `<1.0×10^3` would be flagged high."""
    assert standardize.parse_range(ref, value, unit) == bounds


async def test_a_viral_load_under_its_bound_is_not_flagged(monkeypatch):
    pytest.importorskip("sqlalchemy")
    from mirobody.collect.query import _flag_of

    low = await _saved(monkeypatch, "5.0×10²", "IU/mL", "<1.0×10³")
    high = await _saved(monkeypatch, "1.811E4", "IU/mL", "<1.0E+03")
    assert (_flag_of(low), _flag_of(high)) == ("", "high")


@pytest.mark.parametrize("text,value,unverified", [
    ("HBV-DNA 1.811E4 IU/mL", "1.811E4", False),
    ("HBV-DNA 2.61×10⁴ IU/mL", "2.61×10⁴", False),
    # The same number, spelled another way by the model.
    ("HBV-DNA 2.61×10⁴ IU/mL", "2.61*10^4", False),
    ("HBV-DNA 2.61×10^4 IU/mL", "26100", False),
    # A changed exponent whose digits the page happens to print.
    ("HBV-DNA 2.61×10^5 IU/mL\n10 / 4", "2.61×10^4", True),
    # A count's number is the one before its unit's power.
    ("WBC 45.2×10^6/mL", "45.2", False),
])
async def test_the_evidence_verdict_is_about_the_stored_number(monkeypatch, text, value, unverified):
    from mirobody.collect import observations

    row = await _saved(monkeypatch, value, "IU/mL", text=text)
    assert (row["modality"] == observations.MODALITY_UNVERIFIED) is unverified
