"""A medication row carries the id a model cites it by.

Without one the model made one up: on 2026-12-04 DeepSeek answered a Metformin
plan question with `[r1]`, a row id no tool had shown, and the local runs of
2026-12-08 did the same.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from types import SimpleNamespace

import pytest

from mirobody.kernel import meds

pytest.importorskip("dotenv")
pytest.importorskip("ruamel.yaml")
pytest.importorskip("cryptography")

import mirobody.collect as collect
from mirobody.agent.tools._render import RID_NOTE
from mirobody.agent.tools.medications_service import MedicationsService
from mirobody.collect import citations

_PLAN = meds.MedicationPlan(plan_id="synthetic-plan", concept=meds.MedicationConcept(text="Synthetic metformin"),
                            schedule=(meds.DoseInstruction(),), start=date(2026, 1, 1))
_EVENT = meds.DoseEvent(event_id="synthetic-event", plan_id="synthetic-plan", status="taken",
                        taken_at_ms=int(datetime(2026, 5, 30, 8, tzinfo=UTC).timestamp() * 1000), tz="UTC")


@pytest.mark.parametrize(("view", "row", "key"), [
    ("plan", {"plan_id": "p1"}, "m:p1"),
    ("log", {"plan_id": "p1", "event_id": "e7"}, "d:e7"),
    ("history", {"plan_id": "p1", "start": "2024-09-07"}, "c:p1:2024-09-07"),
    ("log", {"plan_id": "p1"}, ""),
])
def test_each_view_keys_its_rows_by_what_identifies_them(view, row, key):
    assert citations.medication_key(view, row) == key


@pytest.fixture
def minted(monkeypatch):
    keys: list[str] = []

    async def mint(session_id, subject_id, rows):
        keys.extend(key for key, _ in rows)
        return {key: f"r{n}" for n, (key, _) in enumerate(rows, start=1)}

    # Only the package's name, which the service imports at call time. Patching
    # `citations` first made the package's lazy loader cache the fake as the
    # original, and the undo left it there for every later test.
    monkeypatch.setattr(collect, "mint_rids", mint)
    return keys


def _service():
    return MedicationsService(store=SimpleNamespace(list=lambda _: [_PLAN], courses=lambda _: []),
                              dose_log=SimpleNamespace(list=lambda _subject, _window: [_EVENT]),
                              tz=lambda _: "UTC", now=lambda: datetime(2026, 6, 1, tzinfo=UTC))


@pytest.mark.parametrize(("view", "key"), [
    ("plan", "m:synthetic-plan"),
    ("log", "d:synthetic-event"),
    # The store holds no course for the plan: the history shows, and keys,
    # the one its dates imply.
    ("history", "c:synthetic-plan:2026-01-01"),
])
async def test_a_medication_row_is_shown_with_its_rid(minted, view, key):
    result = await _service().query_medications({"user_id": "synthetic-subject", "session_id": "s1"}, view=view)
    assert minted == [key]
    lines = result["result"].splitlines()
    assert any(line.startswith("rid|") or "rid=r1" in line for line in lines)
    assert RID_NOTE in result["result"]
    # The dose's event id names it for the citation; it is not a column.
    assert "synthetic-event" not in result["result"]


async def test_no_session_no_rid(minted):
    result = await _service().query_medications({"user_id": "synthetic-subject"}, view="plan")
    assert minted == [] and "rid" not in result["result"]


async def test_a_failed_mint_still_answers(monkeypatch):
    async def broken(*args, **kwargs):
        raise RuntimeError("database down")

    monkeypatch.setattr(collect, "mint_rids", broken)
    result = await _service().query_medications({"user_id": "synthetic-subject", "session_id": "s1"}, view="plan")
    assert "Synthetic metformin" in result["result"] and RID_NOTE not in result["result"]
