"""The history view says what each course's dose was and when it ended.

On 2026-12-09 a model asked for a Levothyroxine plan's first dose and when it
ended was shown three courses with no dose and no end, each "open", although
two of the plans had ended on 2024-09-07 and 2024-11-01. It swept the view's
end date one day at a time over 49 calls and answered that it had no dose.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from types import SimpleNamespace

import pytest

from mirobody.kernel import meds

TODAY = date(2026, 12, 9)


def _plan(plan_id: str, start: date, end: date | None, ug: float, **kw) -> meds.MedicationPlan:
    return meds.MedicationPlan(
        plan_id=plan_id, concept=meds.MedicationConcept(text="Synthetic levothyroxine"),
        schedule=(meds.DoseInstruction(dose=meds.Dose(ug, "ug"), doses_per_day=1),), start=start, end=end, **kw)


def _open(plan: meds.MedicationPlan) -> meds.Course:
    return meds.Course(plan.plan_id, "", plan.start, None, None)


FIRST = _plan("p25", date(2024, 7, 25), date(2024, 9, 7), 25)
SECOND = _plan("p50", date(2024, 9, 8), date(2024, 11, 1), 50)
CURRENT = _plan("p75", date(2024, 11, 2), None, 75)


def test_an_ended_plans_open_course_reads_completed_on_its_end():
    [course] = meds.settle_courses(FIRST, [_open(FIRST)], today=TODAY)
    assert (course.start, course.end, course.closed_by) == (date(2024, 7, 25), date(2024, 9, 7), "completed")


@pytest.mark.parametrize("plan", [
    CURRENT,                                                      # no end date
    _plan("later", date(2026, 12, 1), date(2026, 12, 31), 25),    # ends after today
    _plan("today", date(2026, 12, 1), TODAY, 25),                 # its last day is today
])
def test_a_course_stays_open_until_its_plans_end_has_passed(plan):
    assert meds.settle_courses(plan, [_open(plan)], today=TODAY) == (_open(plan),)


def test_a_closed_course_keeps_how_it_closed():
    stopped = meds.Course("p25", "", date(2024, 7, 25), date(2024, 8, 1), "stopped")
    assert meds.settle_courses(FIRST, [stopped], today=TODAY) == (stopped,)


@pytest.mark.parametrize(("plan", "expected"), [
    (CURRENT, (date(2024, 11, 2), None, None)),
    (FIRST, (date(2024, 7, 25), date(2024, 9, 7), "completed")),
    (_plan("halted", date(2024, 7, 25), date(2024, 8, 1), 25, status=meds.PLAN_STOPPED, stopped_on=date(2024, 8, 1)),
     (date(2024, 7, 25), date(2024, 8, 1), "stopped")),
])
def test_a_plan_with_no_course_stored_has_the_one_its_dates_imply(plan, expected):
    """The Apple import writes plans with the store's `put`, which stores no
    course, and the history listed stored courses only."""
    [course] = meds.settle_courses(plan, [], today=TODAY)
    assert (course.plan_id, course.start, course.end, course.closed_by) == (plan.plan_id, *expected)


@pytest.mark.parametrize("plan", [
    _plan("intended", date(2027, 1, 1), None, 25),
    _plan("voided", date(2024, 7, 25), None, 25, status=meds.PLAN_ENTERED_IN_ERROR),
])
def test_a_plan_not_yet_started_or_voided_implies_no_course(plan):
    assert meds.settle_courses(plan, [], today=TODAY) == ()


def test_an_imported_plan_with_no_course_is_in_the_history_with_its_dose():
    rows = meds.history_rows([CURRENT, FIRST], {}, today=TODAY)
    assert [(r["schedule"], r["start"], r["end"], r["closed_by"]) for r in rows] == [
        ("75 ug 1x/day", "2024-11-02", "", "open"),
        ("25 ug 1x/day", "2024-07-25", "2024-09-07", "completed"),
    ]


def test_history_rows_carry_the_dose_and_the_settled_end():
    plans = [CURRENT, SECOND, FIRST]
    rows = meds.history_rows(plans, {p.plan_id: [_open(p)] for p in plans}, today=TODAY)
    assert [(r["schedule"], r["start"], r["end"], r["closed_by"]) for r in rows] == [
        ("75 ug 1x/day", "2024-11-02", "", "open"),
        ("50 ug 1x/day", "2024-09-08", "2024-11-01", "completed"),
        ("25 ug 1x/day", "2024-07-25", "2024-09-07", "completed"),
    ]
    assert meds.VIEW_COLUMNS[meds.VIEW_HISTORY][:3] == ("medication", "schedule", "start")


def test_a_window_after_an_ended_course_leaves_it_out():
    rows = meds.history_rows([FIRST], {"p25": [_open(FIRST)]}, window=(date(2025, 1, 1), date(2025, 1, 31)),
                             today=TODAY)
    assert rows == []


async def test_the_tool_answers_the_first_dose_and_its_end_in_one_call():
    pytest.importorskip("dotenv")
    pytest.importorskip("ruamel.yaml")
    pytest.importorskip("cryptography")
    from mirobody.agent.tools.medications_service import MedicationsService

    plans = [CURRENT, SECOND, FIRST]
    service = MedicationsService(
        store=SimpleNamespace(list=lambda _: plans, courses=lambda pid: [_open(p) for p in plans if p.plan_id == pid]),
        dose_log=SimpleNamespace(list=lambda _subject, _window: []),
        tz=lambda _: "UTC", now=lambda: datetime(2026, 12, 9, 12, tzinfo=UTC))
    result = (await service.query_medications({"user_id": "synthetic-subject"}, view="history"))["result"]
    assert "25 ug 1x/day|2024-07-25|2024-09-07|completed" in result
    assert "closed_by=open" not in result
