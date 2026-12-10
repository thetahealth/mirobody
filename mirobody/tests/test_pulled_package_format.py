"""Oura and WHOOP format a pulled package through one implementation.

Each had its own `format_data`, the same thirty lines with the vendor's name
swapped in, and they had drifted: WHOOP dropped a package that named no
account, Oura decoded it and handed on records with an empty user id.
"""

from __future__ import annotations

import asyncio
import json
import pathlib

import pytest

pytest.importorskip("sqlalchemy", reason="the collect layer needs the [app] extra")

import mirobody
from mirobody.collect.ingest import FormatDataContext, FormatDataInput
from mirobody.collect.providers._platform.base import BasePullProvider
from mirobody.collect.providers.mirobody_oura.provider_oura import OuraProvider
from mirobody.collect.providers.mirobody_whoop.provider_whoop import WhoopProvider
from mirobody.kernel import decoders

_SAMPLES = pathlib.Path(mirobody.__file__).resolve().parent / "kernel" / "decoders" / "samples"
_VENDORS = {"oura": OuraProvider, "whoop": WhoopProvider}


def _cases(vendor: str) -> list[dict]:
    found = []
    for path in sorted((_SAMPLES / vendor).glob("*.json")):
        document = json.loads(path.read_text(encoding="utf-8"))
        found.extend(document.get("cases") or [document])
    return found


def _format(vendor: str, payload: dict, *, account: str = "42", tz: str = "UTC"):
    provider = _VENDORS[vendor].__new__(_VENDORS[vendor])  # formatting reads no instance state
    context = FormatDataContext(theta_user_id=account, user_timezone=tz, msg_id="pull-1")
    return asyncio.run(provider.format_data(FormatDataInput(context=context, payload=payload)))


@pytest.mark.parametrize("vendor", sorted(_VENDORS))
def test_format_data_is_the_shared_implementation(vendor):
    assert "format_pulled" in _VENDORS[vendor].format_data.__code__.co_names
    assert _VENDORS[vendor].format_pulled is BasePullProvider.format_pulled


@pytest.mark.parametrize("vendor", sorted(_VENDORS))
def test_every_shipped_sample_formats_to_one_record_per_decoded_fact(vendor):
    cases = _cases(vendor)
    assert cases, f"no samples for {vendor}"
    for case in cases:
        tz = case.get("tz") or "UTC"
        item = case["input"]
        payload = {"data_type": case["data_type"], "data": [item], "timestamp": 1765324800000}
        facts = decoders.decode(vendor, case["data_type"], item, tz, pulled_at_ms=1765324800000,
                                source_record_id=str(item.get("id") or ""))
        result = _format(vendor, payload, tz=tz)
        assert len(result.healthData) == len(facts)
        assert result.metaInfo.userId == "42" and result.metaInfo.timezone == tz
        assert result.processingInfo["provider"] == f"theta_{vendor}"
        assert result.processingInfo["raw_count"] == 1 and result.processingInfo["mapped_count"] == len(facts)


@pytest.mark.parametrize("vendor", sorted(_VENDORS))
def test_a_package_that_names_no_account_formats_to_nothing(vendor):
    case = _cases(vendor)[0]
    payload = {"data_type": case["data_type"], "data": [case["input"]], "timestamp": 1}
    result = _format(vendor, payload, account="")
    assert result.healthData == [] and result.metaInfo.userId == ""


@pytest.mark.parametrize("vendor", sorted(_VENDORS))
def test_an_empty_package_and_a_bare_item_are_both_accepted(vendor):
    case = _cases(vendor)[0]
    assert _format(vendor, {"data_type": case["data_type"], "data": [], "timestamp": 1}).healthData == []
    bare = _format(vendor, {"data_type": case["data_type"], "data": case["input"], "timestamp": 1})
    listed = _format(vendor, {"data_type": case["data_type"], "data": [case["input"]], "timestamp": 1})
    assert len(bare.healthData) == len(listed.healthData)
