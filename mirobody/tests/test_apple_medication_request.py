"""A clinician's order imported from an Apple clinical record starts when the
order says, not on the day it is imported.

`_plan_from_prescription` gave every `MedicationRequest` plan `start=today`
and dropped the dates `meds.from_fhir_medication_request` had read (the
dosage bounds, the dispense validity, `authoredOn`), so each re-import of the
same record moved the plan's start to that day. What the store keeps of a plan
the person has changed is in `test_postgres_regressions.py`.
"""

from __future__ import annotations

from datetime import date

import pytest

pytest.importorskip("dotenv", reason="the provider imports the [parse] stack")

from mirobody.collect.providers.apple import provider as apple

FIRST_IMPORT, SECOND_IMPORT = date(2026, 3, 2), date(2026, 12, 10)


def _order(**fields) -> dict:
    return {
        "resourceType": "MedicationRequest", "id": "mr-synthetic-1", "status": "active", "intent": "order",
        "medicationCodeableConcept": {"text": "Synthetic lisinopril 10 mg"},
        "dosageInstruction": [{"text": "10 mg once daily"}], **fields,
    }


def _plan(entry: dict, today: date):
    return apple._plan_from_entry(entry, subject_id="42", today=today)


@pytest.mark.parametrize("fields,start,end", [
    ({"authoredOn": "2025-06-14T09:30:00Z"}, date(2025, 6, 14), None),
    ({"authoredOn": "2025-06-14",
      "dispenseRequest": {"validityPeriod": {"start": "2025-06-15", "end": "2026-06-15"}}},
     date(2025, 6, 15), date(2026, 6, 15)),
    ({"authoredOn": "2025-06-14",
      "dosageInstruction": [{"text": "10 mg once daily",
                             "timing": {"repeat": {"boundsPeriod": {"start": "2025-06-20", "end": "2025-07-20"}}}}]},
     date(2025, 6, 20), date(2025, 7, 20)),
], ids=["authored", "validity", "dosage-bounds"])
def test_an_order_starts_when_it_says_on_every_import(fields, start, end):
    first, again = _plan(_order(**fields), FIRST_IMPORT), _plan(_order(**fields), SECOND_IMPORT)
    assert (first.start, first.end) == (start, end)
    assert again == first


def test_an_order_with_no_date_starts_the_day_it_is_read():
    assert _plan(_order(), FIRST_IMPORT).start == FIRST_IMPORT


def test_an_end_before_the_start_leaves_the_order_open_rather_than_lost():
    plan = _plan(_order(dosageInstruction=[{"timing": {"repeat": {"boundsPeriod": {"start": "2025-06-20"}}}}],
                        dispenseRequest={"validityPeriod": {"end": "2025-06-01"}}), FIRST_IMPORT)
    assert (plan.start, plan.end) == (date(2025, 6, 20), None)
