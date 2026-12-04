"""The terminology tools' bodies, shared by every surface that offers them.

`resolve_indicator`, `normalize_unit` and `convert_unit` are served by the
HTTP MCP server (`agent/tools/terminology_service.py`; a chat turn does not get
them, see `agent/tool_loader.py::_MCP_ONLY_TOOLS`) and by the stdio server
(`mcp/stdio.py`); `standardize_complaint` by the stdio server. The bodies live
here so that one set of answers backs all of them: two copies of a tool drift,
and a client cannot tell which one it met.

No user data, no network, no key: each answer comes from the vocabularies
shipped in the package.
"""

from __future__ import annotations

import math
from typing import Any

MAX_BATCH = 200


def resolve_indicators(names: list[str]) -> dict[str, Any]:
    """Names as printed to LOINC codes, in order."""
    if not isinstance(names, list) or not names:
        return {"success": False, "error": "names must be a non-empty list of strings."}
    if len(names) > MAX_BATCH:
        return {"success": False, "error": f"Too many names in one call (max {MAX_BATCH})."}
    from mirobody.engine import get_resolver
    from mirobody.engine.resolver import unresolved_kind, unresolved_reason

    resolver = get_resolver()
    results = []
    for raw in names:
        if not isinstance(raw, str) or not raw.strip():
            continue
        r = resolver.resolve(raw)
        row = {
            "name": raw,
            "resolved": r.resolved,
            "loinc": r.loinc,
            "canonical": r.canonical,
            "candidates": r.candidates,
        }
        if not r.resolved:
            row["reason_kind"] = unresolved_kind(r)
            row["reason"] = unresolved_reason(r)
        results.append(row)
    matched = sum(1 for x in results if x["resolved"])
    return {"success": True, "message": f"{matched}/{len(results)} resolved", "results": results}


def normalize_units(units: list[str]) -> dict[str, Any]:
    """Units as printed to canonical UCUM and their LOINC PROPERTY family."""
    if not isinstance(units, list) or not units:
        return {"success": False, "error": "units must be a non-empty list of strings."}
    if len(units) > MAX_BATCH:
        return {"success": False, "error": f"Too many units in one call (max {MAX_BATCH})."}
    from mirobody.units import normalize_unit, unit_family

    results = []
    for raw in units:
        if not isinstance(raw, str) or not raw.strip():
            continue
        ucum = normalize_unit(raw) or ""
        results.append({"unit": raw, "ucum": ucum, "family": (unit_family(ucum) or "") if ucum else ""})
    matched = sum(1 for x in results if x["ucum"])
    return {"success": True, "message": f"{matched}/{len(results)} normalized", "results": results}


def convert_unit(value: float, from_unit: str, to_unit: str, loinc_code: str = "") -> dict[str, Any]:
    """One value between two units; `converted` is None when they do not convert."""
    from mirobody.units import (
        MOLAR_MASS, convert_value, molar_refusal, needs_molar_mass, normalize_unit, scale, unit_family,
    )

    src = normalize_unit(from_unit) or from_unit
    dst = normalize_unit(to_unit) or to_unit
    try:
        number = float(value)
    except (TypeError, ValueError):
        return {"success": False, "error": "value must be a number."}
    # NaN converted to NaN and 1e308 g to Infinity ug, both reported as success.
    if not math.isfinite(number):
        return {"success": False, "error": "value must be a finite number."}
    try:
        converted = convert_value(number, src, dst, loinc_code=(loinc_code or "").strip())
    except (TypeError, ValueError):
        return {"success": False, "error": "value must be a number."}
    if converted is not None and not math.isfinite(converted):
        return {"success": False, "error": f"{value} {from_unit} is out of range in {to_unit}."}
    if converted is None:
        # Two units of one LOINC property where at least one has no parsed
        # dimension (`kcal/(24.h)` and `kcal/d`) are a gap in the factor
        # table, not two different things. Both parsed means the dimensions
        # differ: `kg/m2` and `mg/dL` share `MCnc` and do not convert.
        family = unit_family(src)
        code = (loinc_code or "").strip()
        if needs_molar_mass(src, dst) and not code:
            # Not "these do not convert": the call left out the one input that
            # converts them, and a model told so reported 212 mg/dL and
            # 4.90 mmol/L of one cholesterol as incomparable (#271).
            reason = (
                f"{from_unit} and {to_unit} convert through the analyte's molar mass, which "
                "needs its LOINC code: call again with loinc_code set to the reading's code "
                "(the `code` its row carries, e.g. 2093-3 for total cholesterol)."
            )
        elif needs_molar_mass(src, dst) and (refused := molar_refusal(code)):
            # Not "no molar mass for this code": the analyte has none to carry,
            # and a model told only that would ask for one again (#382).
            reason = (
                f"{from_unit} and {to_unit} do not convert for LOINC {code}: {refused}. "
                "Report the readings separately."
            )
        elif needs_molar_mass(src, dst) and code not in MOLAR_MASS:
            reason = (
                f"{from_unit} and {to_unit} convert through the analyte's molar mass, and this "
                f"engine does not carry one yet for the analyte LOINC {code} measures. "
                "Report the readings separately."
            )
        elif family and family == unit_family(dst) and (scale(src) is None or scale(dst) is None):
            reason = (
                f"Both units measure the same kind of quantity (LOINC property {family}), "
                "but this engine has no conversion factor between them yet. Report the "
                "readings separately."
            )
        else:
            reason = (
                "These units are not interconvertible: they measure different "
                "things (a percentage is not an absolute count). Report the "
                "readings separately."
            )
        return {
            "success": True,
            "converted": None,
            "from_ucum": src,
            "to_ucum": dst,
            "reason": reason,
        }
    return {"success": True, "converted": converted, "from_ucum": src, "to_ucum": dst}


def standardize_complaint(text: str, kind: str = "symptom") -> dict[str, Any]:
    """A complaint (`kind="symptom"`) or a named diagnosis (`"condition"`) in
    the person's own words, as a FHIR Observation coded on ICPC-3. The words
    stay in `code.text`; `coding` is absent when the vocabulary abstains, and
    the `coding-decision` extension's `reason` says why."""
    from mirobody.standardize.icpc3 import ICPC3_SYSTEM, resolve_condition, resolve_symptom

    words = (text or "").strip()
    if not words:
        return {"success": False, "error": "text must be a non-empty string."}
    if kind not in ("symptom", "condition"):
        return {"success": False, "error": 'kind must be "symptom" or "condition".'}
    coding = resolve_symptom(words) if kind == "symptom" else resolve_condition(words)
    code: dict[str, Any] = {"text": words}
    if coding.outcome == "coded" and coding.code:
        code["coding"] = [{"system": ICPC3_SYSTEM, "code": coding.code, "display": coding.display}]
    from mirobody.engine.observation import decision_extension

    fields = {
        "kind": kind,
        "outcome": coding.outcome,
        "release": coding.release,
        "reason": coding.reason,
        # icpc3.resolve's evidence: which rule matched, and which leading
        # time/frequency words (if any) were stripped before it did, so a
        # caller can see "最近老是头疼" coded as 头疼 rather than guess it.
        "evidence": list(coding.evidence),
    }
    return {"resourceType": "Observation", "status": "final", "code": code, "extension": [decision_extension(fields)]}


__all__ = ["MAX_BATCH", "convert_unit", "normalize_units", "resolve_indicators", "standardize_complaint"]
