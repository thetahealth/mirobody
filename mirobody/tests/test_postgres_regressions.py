"""Synthetic write/read regressions executed against PostgreSQL, including CI.

Set MIROBODY_TEST_POSTGRES_DSN to a disposable PostgreSQL database. Every test
creates and drops its own schema; no application account or document is read.
"""

from __future__ import annotations

import argparse
import asyncio
import importlib
import os
import re
import statistics
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from .test_collect_regressions import _EXPORT_COLLISIONS

DSN = os.environ.get("MIROBODY_TEST_POSTGRES_DSN", "")
pytestmark = [pytest.mark.needs_db, pytest.mark.skipif(not DSN, reason="MIROBODY_TEST_POSTGRES_DSN is not set")]


async def test_catalogue_keeps_serum_sodium_dietary_sodium_and_walking_identities(database):
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    at = datetime(2026, 1, 1, tzinfo=UTC)
    report = await observations.ingest("1", [
        observations.Draft(name_text="serumSodium", value_text="140", unit_text="mmol/L", observed_start=at),
        observations.Draft(name_text="sodium", value_text="500", unit_text="mg", observed_start=at),
        observations.Draft(name_text="walkingSpeeds", value_text="1.2", unit_text="m/s", observed_start=at),
    ], observations.Provenance("device-sensed", "device", "synthetic-catalogue"), user_tz="UTC")
    assert report.inserted == 3
    rows = await database("SELECT name_text, code, series_id, unit_ucum FROM v_observation", log_sql=False)
    by_name = {r["name_text"]: r for r in rows}
    assert by_name["serumSodium"]["code"] == "2951-2"
    assert by_name["serumSodium"]["unit_ucum"] == "mmol/L"
    assert by_name["sodium"]["code"] == "sodium"
    assert by_name["sodium"]["unit_ucum"] == "mg"
    assert by_name["walkingSpeeds"]["code"] == "walkingSpeeds"
    assert len({r["series_id"] for r in rows}) == 3
    latest = await PostgresHealthQuery().latest("1", query.Selection(indicators=("2951-2",)), query.Window(0, 0, "UTC"))
    assert len(latest) == 1 and latest[0]["code"] == "2951-2"


async def test_competing_printed_units_do_not_create_a_canonical_glucose_value(database):
    from mirobody.collect import observations

    await observations.ingest("1", [observations.Draft(
        name_text="Glucose", value_text="90", unit_text="mg/dL, mmol/L",
        observed_start=datetime(2026, 1, 1, tzinfo=UTC),
    )], observations.Provenance("lab-report", "file", "th_files:synthetic-units"), user_tz="UTC")
    [row] = await database("SELECT outcome, value_canonical FROM v_observation", log_sql=False)
    assert row["outcome"] == "needs-input"
    assert row["value_canonical"] is None


async def test_uncoded_device_durations_with_no_canonical_column_still_read_in_their_unit(database):
    """#297's swap is read-side only on purpose: `standardize.code`'s
    device-namespace branch (`dailyAwakeTime`, 103210-1 unverified, so
    `Metric.canonical` files it under `mirobody-device:dailyAwakeTime`
    rather than a code) writes `value_canonical`/`unit_canonical` as NULL,
    the same as every row this writer has ever produced for such a name —
    a reading stored before this release has the identical shape, so
    upgrading needs no `recode`. The series still reads in `min`, converted
    from `value_num`/`unit_ucum` entirely at query time
    (`collect.query._series_unit`'s `stored_factor`, `_VALUE_STD`'s own
    fallback branch, never a stored canonical pair)."""
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    drafts = [
        observations.Draft(name_text="dailyAwakeTime", value_text=str(ms), unit_text="ms",
                            observed_start=datetime(2026, 1, 1 + i, tzinfo=UTC))
        for i, ms in enumerate([1_800_000, 2_400_000])  # 30 min, 40 min
    ]
    prov = observations.Provenance("device-sensed", "device", "device:garmin", vendor="garmin")
    report = await observations.ingest("1", drafts, prov, user_tz="UTC")
    assert report.inserted == 2

    rows = await database(
        "SELECT series_id, value_canonical, unit_canonical, unit_ucum FROM v_observation WHERE name_text = :name",
        {"name": "dailyAwakeTime"}, log_sql=False,
    )
    assert len(rows) == 2
    assert all(r["value_canonical"] is None and r["unit_canonical"] is None for r in rows)
    assert all(r["unit_ucum"] == "ms" for r in rows)
    assert {r["series_id"] for r in rows} == {"mirobody-device:dailyAwakeTime"}

    [stats] = await PostgresHealthQuery().stats(
        "1", query.Selection(indicators=("dailyAwakeTime",)), query.Window(0, 0, "UTC"),
    )
    assert stats["unit"] == "min"
    assert stats["avg"] == pytest.approx(35.0)
    assert stats["last"] == "40.0"


async def test_a_historical_import_and_a_fresh_one_of_the_same_uncoded_series_agree(database):
    """A mixed series: one reading from a simulated earlier import and one
    from a later one, both of a name #297 names (`sleepAnalysis_Asleep
    (Total)`, no code at all). Since the writer never canonicalizes either
    one (the fix stays read-side, `value_canonical` would be NULL for a row
    from 1.6.2 and for one written today alike), the two are indistinguishable
    in storage; the series still has to read both in `h`, converted off the
    same `stored_factor` path, not a per-row canonical check that would
    silently drop whichever reading lacks one."""
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    prov = observations.Provenance("device-sensed", "device", "device:apple", vendor="apple")
    earlier = await observations.ingest("1", [observations.Draft(
        name_text="sleepAnalysis_Asleep(Total)", value_text="25200000", unit_text="ms",  # 7.0 h
        observed_start=datetime(2026, 1, 1, tzinfo=UTC),
    )], prov, user_tz="UTC")
    assert earlier.inserted == 1
    later = await observations.ingest("1", [observations.Draft(
        name_text="sleepAnalysis_Asleep(Total)", value_text="23400000", unit_text="ms",  # 6.5 h
        observed_start=datetime(2026, 1, 2, tzinfo=UTC),
    )], prov, user_tz="UTC")
    assert later.inserted == 1

    rows = await database(
        "SELECT value_canonical, unit_canonical FROM v_observation WHERE name_text = :name",
        {"name": "sleepAnalysis_Asleep(Total)"}, log_sql=False,
    )
    assert len(rows) == 2 and all(r["value_canonical"] is None and r["unit_canonical"] is None for r in rows)

    [stats] = await PostgresHealthQuery().stats(
        "1", query.Selection(indicators=("sleepAnalysis_Asleep(Total)",)), query.Window(0, 0, "UTC"),
    )
    assert stats["unit"] == "h"
    assert stats["count"] == 2
    assert stats["avg"] == pytest.approx(6.75)
    assert stats["first"] == "7.00" and stats["last"] == "6.50"


@pytest.fixture
async def database(monkeypatch):
    import psycopg
    from psycopg import sql
    from sqlalchemy.engine import make_url
    from sqlalchemy.ext.asyncio import create_async_engine
    from mirobody.collect import observations
    from mirobody.task import ProfileRefreshTask
    from mirobody.kernel.infra import db
    from mirobody.kernel import tasks

    schema = "regression_" + uuid4().hex
    driver_url = make_url(DSN).set(drivername="postgresql")
    connection = await psycopg.AsyncConnection.connect(driver_url.render_as_string(hide_password=False), autocommit=True)
    engine = None
    spawned_before = set(tasks._BACKGROUND_TASKS)
    try:
        await connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        await connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        # Identity functions keep these synthetic SQL fixtures independent of
        # a deployment's encryption key. Encryption has its own security gate.
        await connection.execute("CREATE FUNCTION encrypt_content(text) RETURNS text LANGUAGE SQL IMMUTABLE AS $$SELECT nullif($1,'')$$")
        await connection.execute("CREATE FUNCTION decrypt_content(text) RETURNS text LANGUAGE SQL IMMUTABLE AS $$SELECT $1$$")
        root = Path(__file__).resolve().parents[1]
        for file in ("10_accounts.sql", "20_files.sql", "30_observations.sql", "31_medications.sql", "32_genomics.sql",
                     "40_devices.sql", "41_device_rules.sql", "62_personal_mcp.sql"):
            await connection.execute((root / "schema" / file).read_text(encoding="utf-8"))
        await connection.execute("INSERT INTO health_app_user(is_del,email,tz) VALUES (false,'synthetic@example.invalid','UTC')")
        await connection.execute((root / "schema" / "50_chat.sql").read_text(encoding="utf-8"))
        engine = create_async_engine(make_url(DSN).set(drivername="postgresql+psycopg"),
                                     connect_args={"options": f"-c search_path={schema} -c timezone=UTC"})
        monkeypatch.setattr(db, "_provider", lambda _: engine)
        monkeypatch.setattr(db, "_engines", {})
        monkeypatch.setattr(observations, "_range_rules", None)
        monkeypatch.setattr(ProfileRefreshTask, "enqueue", AsyncMock())
        yield db.execute_query
    finally:
        # Work the code under test spawned and never awaited still writes into
        # this schema: a file delete erases its readings in the background.
        # That erase held th_observation while DROP SCHEMA held th_extraction,
        # and Postgres aborted one of the two (103 deadlocks in 200 runs). The
        # schema goes once the last of them, and any they started, has ended;
        # a failure among them is logged by `spawn`.
        while running := [t for t in tasks._BACKGROUND_TASKS - spawned_before if not t.done()]:
            await asyncio.gather(*running, return_exceptions=True)
        if engine is not None:
            await engine.dispose()
        await connection.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        await connection.close()


async def _untitled_session():
    from mirobody.agent.chat import session

    return (await session.create_session("1", "1"))["data"]["session_id"]


async def _title(database, session_id):
    return await database("SELECT summary, query_user_id, in_use FROM th_sessions WHERE session_id = :s",
                          {"s": session_id})


async def test_a_question_never_gets_a_link_to_the_file_it_names(database, monkeypatch):
    """The history signs the links of an uploaded file's message. It signed
    any content that parsed to one, and a question is whatever was typed: one
    spelled like that message came back with a link to the key it named,
    whoever the file belonged to."""
    import json

    from mirobody.agent.chat import message

    signed = AsyncMock(return_value="https://storage.invalid/signed")
    monkeypatch.setattr(message, "regenerate_file_url", signed)
    typed = json.dumps({"files": [{"file_key": "uploads/not-mine.pdf", "file_name": "x.pdf"}], "url_full": []})
    await message.save_message("1", "1", typed, "user", "s-typed", "web", msg_id="q-typed")
    await message.save_message("1", "1", {"files": [{"file_key": "uploads/mine.pdf", "file_name": "mine.pdf"}]},
                               "user", "s-typed", "web", msg_id="u-1", message_type="file")

    history = {m["id"]: m for m in await message.get_chat_history("1", "s-typed")}

    assert history["q-typed"]["content"] == typed
    assert "storage.invalid" not in str(history["q-typed"])
    assert history["u-1"]["content_dict"]["files"][0]["url_full"] == "https://storage.invalid/signed"
    assert [c.args[0] for c in signed.await_args_list] == ["uploads/mine.pdf"]


async def test_a_session_keeps_the_first_title_it_is_given(database):
    """`/api/session` makes the row untitled; the first title fills it and a
    later one does not replace it. No row is made where there was none."""
    from mirobody.agent.chat import summary

    session_id = await _untitled_session()
    assert await summary.save_conversation_summary("1", session_id, "LDL trend")
    assert not await summary.save_conversation_summary("1", session_id, "Statin question")
    assert not await summary.save_conversation_summary("2", session_id, "Someone else's")
    assert await _title(database, session_id) == [{"summary": "LDL trend", "query_user_id": "1", "in_use": True}]

    await database("UPDATE th_sessions SET summary = 'New Session' WHERE session_id = :s", {"s": session_id})
    assert await summary.save_conversation_summary("1", session_id, "Sleep")
    assert not await summary.save_conversation_summary("1", "synthetic-no-session", "Sleep")
    assert await database("SELECT count(*) AS n FROM th_sessions") == [{"n": 1}]


async def test_two_turns_titling_one_session_at_once_leave_one_title(database):
    from mirobody.agent.chat import summary

    session_id = await _untitled_session()
    written = await asyncio.gather(*(summary.save_conversation_summary("1", session_id, t) for t in ("A", "B")))
    assert sorted(written) == [False, True]
    assert (await _title(database, session_id))[0]["summary"] == ("A" if written[0] else "B")


async def test_a_first_turn_titles_the_session_and_a_second_asks_no_model(database, monkeypatch):
    from mirobody.agent.chat import summary, turn

    session_id = await _untitled_session()
    await database("INSERT INTO th_messages(id, user_id, session_id, role, content, message_type) "
                   "VALUES ('synthetic-m1', '1', :s, 'user', 'How is my LDL trending?', 'text')", {"s": session_id})
    model = AsyncMock(side_effect=["LDL trend", "Statin question"])
    monkeypatch.setattr(summary, "async_get_text_completion", model)
    await turn._summarize_once("1", session_id)
    await turn._summarize_once("1", session_id)
    assert (await _title(database, session_id))[0]["summary"] == "LDL trend"
    assert model.await_count == 1


async def _write_glucose():
    from mirobody.collect import observations

    return await observations.ingest("1", [
        observations.Draft(name_text="FPG", value_text="4.76", note_text="synthetic printed timing context",
                           observed_start=datetime(2026, 1, 1, tzinfo=UTC)),
        observations.Draft(name_text="FPG", value_text="6.0", unit_text="mmol/L", observed_start=datetime(2026, 1, 2, tzinfo=UTC)),
    ], observations.Provenance(modality="lab-report", source_kind="file", source_ref="th_files:synthetic-glucose"), user_tz="UTC")


@pytest.mark.parametrize("zone", ["UTC", "UTC+08:00", "UTC-05:30", "Asia/Shanghai", "America/New_York"])
async def test_reading_times_retain_microseconds_across_raw_latest_and_records(database, zone):
    from datetime import timedelta, timezone
    from zoneinfo import ZoneInfo
    from mirobody.collect.observations import Draft, Provenance, ingest
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    if zone.startswith(("UTC+", "UTC-")):
        hours, minutes = map(int, zone[4:].split(":"))
        delta = timedelta(hours=hours, minutes=minutes)
        local_zone = timezone(delta if zone[3] == "+" else -delta)
    else:
        local_zone = ZoneInfo(zone)
    base = datetime(2026, 6, 1, 23, 59, 59, tzinfo=UTC)
    instants = [base + timedelta(microseconds=n) for n in (0, 1, 10, 100, 1000, 10000, 100000, 120000, 123456, 999999, 1000000, 1000001)]
    drafts = [Draft(name_text=f"Synthetic clock {i}", value_text=str(i), tz=zone, observed_start=at)
              for i, at in enumerate(instants)]
    report = await ingest("1", drafts, Provenance("device-sensed", "device", "synthetic-subsecond"), user_tz="UTC")
    assert report.inserted == len(drafts)
    expected = {}
    for row_id, instant in zip(report.ids, instants, strict=True):
        local = instant.astimezone(local_zone).replace(tzinfo=None)
        text = local.isoformat(sep=" ")
        expected[row_id] = text.rstrip("0").rstrip(".") if local.microsecond else text
    hq = PostgresHealthQuery()
    selection = query.Selection(indicators=tuple(d.name_text for d in drafts))
    window = query.Window(0, 0, "UTC")
    for rows in (await hq.readings("1", selection, window, limit=50),
                 await hq.latest("1", selection, window),
                 (await hq.records("1", limit=None))["rows"],
                 (await hq.records("1", created_since=datetime(2026, 1, 1, tzinfo=UTC), limit=None))["rows"]):
        assert {row["row_id"]: row["time"] for row in rows} == expected


async def test_confirmation_without_unit_does_not_silently_join_a_standard_series(database):
    router = importlib.import_module("mirobody.server.routers.indicator_router")
    report = await _write_glucose()
    assert report.inserted == 2
    response = await router.confirm_code(router.CodeConfirmation(id=report.ids[0], code="14771-0"), "1")
    assert response.code == 400
    rows = await database("SELECT outcome, series_id FROM v_observation WHERE id=:id", {"id": report.ids[0]}, log_sql=False)
    assert rows[0]["outcome"] == "needs-input"
    assert rows[0]["series_id"].startswith("local:")
    assert not await database("SELECT id FROM th_coding_alias", log_sql=False)


async def test_confirmation_http_does_not_write_another_persons_record(database):
    from fastapi import FastAPI
    from httpx import ASGITransport, AsyncClient

    router = importlib.import_module("mirobody.server.routers.indicator_router")
    report = await _write_glucose()
    app = FastAPI()
    app.include_router(router.router)
    app.dependency_overrides[router.verify_token] = lambda: "2"
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/api/v1/health-indicators/confirm-code",
                                     json={"id": report.ids[0], "code": "14771-0", "unit": "mmol/L"})
    assert response.json()["code"] == 404
    assert not await database("SELECT id FROM th_coding_alias", log_sql=False)
    count = await database("SELECT count(*) AS n FROM th_observation", log_sql=False)
    assert count[0]["n"] == 2


async def test_confirmed_unit_preserves_original_and_both_readings_enter_statistics(database):
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query
    from mirobody.kernel.req_ctx import set_req_ctx

    router = importlib.import_module("mirobody.server.routers.indicator_router")
    report = await _write_glucose()
    response = await router.confirm_code(router.CodeConfirmation(id=report.ids[0], code="14771-0", unit="mmol/L"), "1")
    assert response.code == 0
    assert response.data["id"] != report.ids[0]
    stored = await database("SELECT unit_text FROM th_observation WHERE id=:id", {"id": report.ids[0]}, log_sql=False)
    assert stored[0]["unit_text"] == ""
    rows = await database("SELECT outcome, value_canonical, unit_canonical, decrypt_content(note_text) AS note "
                          "FROM v_observation ORDER BY observed_start", log_sql=False)
    assert len(rows) == 2
    assert all(r["outcome"] == "coded" and r["value_canonical"] is not None for r in rows)
    assert float(rows[0]["value_canonical"]) == pytest.approx(0.00476)
    assert rows[0]["note"] == "synthetic printed timing context"
    # Read as a Chinese reader reads glucose, in mmol/L (#390).
    with set_req_ctx({"language": "zh-CN"}):
        stats = await PostgresHealthQuery().stats("1", query.Selection(indicators=("14771-0",)),
                                                  query.Window(0, 0, "UTC"))
    assert stats[0]["count"] == stats[0]["numeric_count"] == 2
    assert (stats[0]["avg"], stats[0]["unit"]) == (pytest.approx(5.38), "mmol/L")
    later = await observations.ingest("1", [observations.Draft(name_text="FPG", value_text="5.1",
        observed_start=datetime(2026, 1, 3, tzinfo=UTC))],
        observations.Provenance(modality="lab-report", source_kind="file", source_ref="th_files:synthetic-later"), user_tz="UTC")
    rows = await database("SELECT outcome, series_id FROM v_observation WHERE id=:id", {"id": later.ids[0]}, log_sql=False)
    assert rows[0]["outcome"] == "needs-input"
    assert rows[0]["series_id"].startswith("local:")


async def test_a_mixed_unit_mean_keeps_its_precision_and_a_single_basis(database):
    from mirobody.kernel import units
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    drafts = [observations.Draft(name_text=name, value_text=value, unit_text=unit,
                                 observed_start=datetime(2026, 1, day, tzinfo=UTC))
              for name, value, unit, day in (("Creatinine", "80", "umol/L", 1), ("Creatinine", "0.9", "mg/dL", 2),
                                             ("Albumin", "40", "g/L", 1), ("Albumin", "600", "umol/L", 2))]
    await observations.ingest("1", drafts, observations.Provenance(modality="lab-report", source_kind="file",
                                                                   source_ref="th_files:synthetic-units"), user_tz="UTC")
    store, window = PostgresHealthQuery(), query.Window(0, 0, "UTC")
    creatinine, albumin = query.Selection(indicators=("2160-0",)), query.Selection(indicators=("1751-7",))
    # An English reader reads creatinine in its reference unit, mg/dL (#390):
    # 80 umol/L is 0.905 mg/dL, three figures as printed, and every statistic
    # is over the numbers shown. In mol/L, rounded to four places, the mean
    # once read 0.0001.
    [stats] = await store.stats("1", creatinine, window)
    [month] = await store.buckets("1", creatinine, window, resolution="month", limit=10)
    factor = units.canonicalize(1.0, "mg/dL", loinc_code="2160-0").value
    exact = [float(r["value_canonical"]) / factor for r in await database(
        "SELECT value_canonical FROM v_observation WHERE series_id=:series ORDER BY observed_start",
        {"series": stats["series"]}, log_sql=False)]
    assert f"{exact[0]:.3f}" == "0.905" and exact[0] != 0.905
    shown = [0.905, 0.9]
    for row in (stats, month):
        assert row["unit"] == "mg/dL"
        assert row["avg"] == pytest.approx(statistics.mean(shown), rel=1e-9)
    assert stats["median"] == pytest.approx(statistics.median(shown), rel=1e-9)
    assert stats["stddev"] == pytest.approx(statistics.stdev(shown), rel=1e-6)
    assert (stats["first"], stats["last"], stats["change"]) == ("0.905", "0.9", pytest.approx(-0.005, abs=1e-9))
    # No molar mass joins albumin's g/dL to umol/L (a protein, `units.molar_refusal`):
    # the series reads in its reference unit, g/dL, where 40 g/L is 4.0, and
    # 600 umol/L is left out of every number rather than averaged in.
    [stats] = await store.stats("1", albumin, window)
    [month] = await store.buckets("1", albumin, window, resolution="month", limit=10)
    assert (stats["count"], stats["unconverted"], stats["mixed_units"]) == (2, 1, True)
    assert stats["median"] == pytest.approx(4.0) and stats["stddev"] is None
    for row in (stats, month):
        assert (row["min"], row["max"], row["avg"], row["unit"]) == (
            pytest.approx(4.0), pytest.approx(4.0), pytest.approx(4.0), "g/dL")



async def test_a_series_printed_in_two_units_is_answered_in_one(database):
    """Issue #271: total cholesterol and LDL from a US lab in mg/dL and a
    Chinese lab in mmol/L. Each pair is one series, and the web chart drew a
    fall from 212 to 4.9 while the stats row answered in mol/L, which a small
    model called incomparable. Every view now answers in one unit, the one the
    reader's language reads cholesterol in (#390): mmol/L for a Chinese reader,
    mg/dL for an English one, with the range converted too; what the report
    printed rides in `printed` for the web's source view and never reaches the
    model."""
    from mirobody.agent.tools._render import render_compact, render_rest
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel.req_ctx import set_req_ctx

    labs = {
        "th_files:synthetic-us-lab": (datetime(2025, 3, 10, tzinfo=UTC), (
            ("Cholesterol, Total", "212", "mg/dL", "<200"), ("LDL Cholesterol", "138", "mg/dL", "<100"))),
        "th_files:synthetic-cn-lab": (datetime(2026, 6, 20, tzinfo=UTC), (
            ("总胆固醇", "4.90", "mmol/L", "3.0-5.18"), ("低密度脂蛋白胆固醇", "3.10", "mmol/L", "<3.37"))),
    }
    for ref, (day, rows) in labs.items():
        await observations.ingest("1", [observations.Draft(name_text=n, value_text=v, unit_text=u, ref_text=r,
                                                           observed_start=day) for n, v, u, r in rows],
                                  observations.Provenance("lab-report", "file", ref), user_tz="UTC")
    service = HealthIndicatorsService(PostgresHealthQuery(reported=False))

    async def ask(language="zh-CN", **args):
        with set_req_ctx({"language": language}):
            return await service.envelope({"user_id": "1"}, **args)

    english = await ask("en", indicators=["2093-3"])
    assert [(r["value"], r["unit"], r["ref"], r["code"]) for r in english.data] == [
        ("189", "mg/dL", "116-200", "2093-3"), ("212", "mg/dL", "<200", "2093-3")]

    raw = await ask(indicators=["2093-3"])
    newest, older = raw.data
    assert [(r["value"], r["unit"], r["ref"]) for r in raw.data] == [("4.90", "mmol/L", "3.0-5.18"),
                                                                      ("5.48", "mmol/L", "<5.17")]
    assert older["converted"] and older["printed"] == {"name": "Cholesterol, Total", "value": "212", "unit": "mg/dL",
                                                       "ref": "<200", "code": "2093-3"}
    # A value in mmol/L is the [Moles/volume] measurement, whatever code its report got.
    assert older["code"] == newest["code"] == "14647-2"
    assert render_rest(raw)["rows"][1]["printed"]["value"] == "212"

    [stats] = (await ask(indicators=["2093-3"], view="stats")).data
    assert (stats["unit"], stats["first"], stats["last"]) == ("mmol/L", "5.48", "4.90")
    # 212 mg/dL is 5.48 mmol/L on the page and in every statistic.
    assert (stats["min"], stats["max"]) == (4.9, 5.48)
    assert stats["change"] == pytest.approx(-0.58, abs=1e-9) and stats["unconverted"] == 0
    [latest] = (await ask(indicators=["2093-3"], view="latest")).data
    assert (latest["value"], latest["unit"]) == ("4.90", "mmol/L")
    months = (await ask(indicators=["2093-3"], view="month")).data
    assert [(m["unit"], m["avg"]) for m in months] == [("mmol/L", 5.48), ("mmol/L", 4.9)]
    catalog = {r["code"]: r for r in (await ask()).data}
    assert (catalog["14647-2"]["latest_value"], catalog["14647-2"]["unit"]) == ("4.90", "mmol/L")
    [ldl, _] = (await ask(indicators=["LDL Cholesterol"])).data[::-1]
    assert (ldl["value"], ldl["unit"], ldl["ref"]) == ("3.57", "mmol/L", "<2.59")

    # What the model reads: one unit, and nothing the report printed in the other.
    for args in ({"indicators": ["2093-3", "13457-7"]}, {"indicators": ["2093-3"], "view": "stats"},
                 {"indicators": ["2093-3"], "view": "latest"}, {"indicators": ["2093-3"], "view": "month"}, {}):
        text = render_compact(await ask(**args))
        for printed in ("mg/dL", "212", "138", "<200", "<100", "mixed_units"):
            assert printed not in text, (args, printed)
        assert not re.search(r"(?<![mµu])mol/L", text), args
    assert "5.48" in render_compact(raw)


async def test_a_readings_flag_judges_the_stored_value_not_the_extractors_opinion(database):
    """A report's printed flag, or the extraction's own `status`, used to be
    stored and read back exactly as given. Asked which values a check-up
    put outside their reference range, a small local model answered with
    every printed arrow plus an in-range glucose its own `status` had
    marked `high`; separately, an OCR pass that lost a printed `↑` left a
    genuinely out-of-range reading with no flag stored at all, although its
    value and range both parsed cleanly. `collect/query.py::_flag_of` now
    judges the stored value against the stored range at read time, for the
    readings list, the latest value, the records export and every citation;
    the write side (`indicator_store.value_and_flag`) keeps a model's
    `status` only where no number can be compared.

    Triglycerides carries two readings in two units (mg/dL, g/L; a plain
    mass-over-volume conversion, so it needs no molar mass or a recognized
    name to fold): one above its own range with no printed flag, one inside
    its own range that the extractor marked `high`. Whichever unit the
    series ends up DISPLAYED in, each reading's flag must still come from
    its OWN stored value against its OWN stored range, never the other's,
    and never the display conversion of either."""
    from mirobody.collect.files.services.indicator_store import save_indicators_to_db
    from mirobody.collect.query import PostgresHealthQuery, export_row
    from mirobody.kernel import query

    indicators = [
        {"original_indicator": "ALT", "value": "92↑", "unit": "U/L", "reference_range": "7-40",
         "status": "", "detection_method": "laboratory", "date_time": "2026-01-01"},
        {"original_indicator": "WBC", "value": "2.9↓", "unit": "10^9/L", "reference_range": "4.0-10.0",
         "status": "", "detection_method": "laboratory", "date_time": "2026-01-01"},
        {"original_indicator": "TSH", "value": "0.1 L", "unit": "mIU/L", "reference_range": "0.4-4.0",
         "status": "", "detection_method": "laboratory", "date_time": "2026-01-01"},
        # The printed arrow an OCR pass lost: no flag stored, but the stored
        # value and range still parse, so the read side judges it anyway.
        {"original_indicator": "Triglycerides", "value": "280", "unit": "mg/dL", "reference_range": "0-170",
         "status": "", "detection_method": "laboratory", "date_time": "2026-01-01"},
        {"original_indicator": "Creatinine", "value": "130", "unit": "umol/L", "reference_range": "44-115",
         "status": "high", "detection_method": "laboratory", "date_time": "2026-01-01"},
        # Inside its OWN range (0-1.70 g/L), printed later in a different
        # unit than the first Triglycerides row: the extractor's `high` must
        # not survive, whichever unit the series displays in.
        {"original_indicator": "Triglycerides", "value": "1.00", "unit": "g/L", "reference_range": "0-1.70",
         "status": "high", "detection_method": "laboratory", "date_time": "2026-01-05"},
        # The evidence this fix is for: printed with no flag, inside its own
        # range, the extractor's `status` said `high` anyway.
        {"original_indicator": "Glucose", "value": "5.6", "unit": "mmol/L", "reference_range": "3.9-6.1",
         "status": "high", "detection_method": "laboratory", "date_time": "2026-01-01"},
        {"original_indicator": "HBsAg", "value": "阳性", "unit": "", "reference_range": "阴性",
         "status": "high", "detection_method": "laboratory", "date_time": "2026-01-01"},
    ]
    report = await save_indicators_to_db(
        "1", indicators, datetime(2026, 1, 1, tzinfo=UTC), "extracted", "synthetic-flags-report",
    )
    assert report.inserted == len(indicators)

    series_rows = await database(
        "SELECT DISTINCT name_text, series_id FROM v_observation WHERE user_id = '1'", log_sql=False)
    series_of = {r["name_text"]: r["series_id"] for r in series_rows}
    triglyceride_sid = series_of["Triglycerides"]
    assert {r["series_id"] for r in series_rows if r["name_text"] == "Triglycerides"} == {triglyceride_sid}

    hq = PostgresHealthQuery(reported=False)
    sel = query.Selection(indicators=tuple(series_of.values()))
    window = query.Window(0, 0, "UTC")

    # Every series but Triglycerides (two readings, two units) has one.
    expected_single = {"ALT": "high", "WBC": "low", "TSH": "low", "Creatinine": "high",
                       "Glucose": "", "HBsAg": "high"}
    name_of = {sid: name for name, sid in series_of.items()}

    def shape(rows):
        single, triglycerides = {}, []
        for r in rows:
            if r["series"] == triglyceride_sid:
                triglycerides.append(r)
            else:
                single[name_of[r["series"]]] = r["flag"]
        return single, triglycerides

    readings = await hq.readings("1", sel, window, limit=10)
    single, triglycerides = shape(readings)
    assert single == expected_single
    assert len(triglycerides) == 2
    by_unit = {t["printed"]["unit"]: t["flag"] for t in triglycerides}
    assert by_unit == {"mg/dL": "high", "g/L": ""}
    # Exactly six readings are flagged: the five numeric ones out of their
    # own range, and the one qualitative result.
    assert sum(1 for r in readings if r["flag"]) == 6

    # `latest` is one row per series, the newest inside the window: the
    # Triglycerides pair's own newer reading (g/L, in range), still judged
    # by its own value and range, never the older mg/dL row's.
    latest = await hq.latest("1", sel, window)
    single, [newest] = shape(latest)
    assert single == expected_single
    assert (newest["printed"]["unit"], newest["flag"]) == ("g/L", "")

    records = await PostgresHealthQuery(reported=False).records("1", kind="all", limit=None)
    exported = [export_row(r) for r in records["rows"]]
    assert sum(1 for r in exported if r["flag"]) == 6
    by_series_export: dict[str, list[dict]] = {}
    for r in exported:
        by_series_export.setdefault(r["series"], []).append(r)
    for name, flag in expected_single.items():
        [row] = by_series_export[series_of[name]]
        assert row["flag"] == flag
    triglyceride_export = {r["printed_unit"]: r["flag"] for r in by_series_export[series_of["Triglycerides"]]}
    assert triglyceride_export == {"mg/dL": "high", "g/L": ""}


async def test_flagged_only_keeps_exactly_the_rows_the_flag_column_marks(database):
    """`_FLAGGED` (SQL) and `_flag_of` (Python) are one rule written twice, so
    one set of rows goes through both: every branch, with a printed flag the
    row's own numbers contradict, a comparator, one-sided ranges, a value on
    its bound, a qualitative result, and no range at all (#480)."""
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    cases = [  # value, range, printed flag, expected flag
        ("5.6", "3.9-6.1", "", ""), ("5.6", "3.9-6.1", "high", ""), ("9.2", "3.9-6.1", "", "high"),
        ("9.2", "3.9-6.1", "low", "high"), ("2.9", "3.9-6.1", "", "low"), ("6.1", "3.9-6.1", "", ""),
        ("6.0", "<5.2", "", "high"), ("3.0", "<5.2", "", ""), ("30", ">40", "", "low"), ("50", ">40", "", ""),
        ("<0.5", "1.0-3.0", "", ""), ("<0.5", "1.0-3.0", "low", "low"), ("7.7", "", "", ""),
        ("7.7", "", "high", "high"), ("Positive", "Negative", "high", "high"), ("Negative", "Negative", "", ""),
    ]
    report = await observations.ingest("1", [
        observations.Draft(name_text=f"Synthetic marker {i}", value_text=value, unit_text="", ref_text=ref,
                           flag_text=flag, observed_start=datetime(2026, 1, 1, tzinfo=UTC))
        for i, (value, ref, flag, _) in enumerate(cases)
    ], observations.Provenance("lab-report", "file", "th_files:synthetic-flags"), user_tz="UTC")
    assert report.inserted == len(cases)

    hq, window = PostgresHealthQuery(), query.Window(0, 0, "UTC")
    everything = query.Selection(indicators=tuple(f"Synthetic marker {i}" for i in range(len(cases))))
    flags = {r["indicator"]: r["flag"] for r in await hq.readings("1", everything, window, limit=5)}
    assert flags == {f"Synthetic marker {i}": case[3] for i, case in enumerate(cases)}
    marked = {name: flag for name, flag in flags.items() if flag}
    for sel in (everything, query.Selection()):
        for rows in (await hq.readings("1", sel, window, limit=5, flagged_only=True),
                     await hq.latest("1", sel, window, flagged_only=True)):
            assert {r["indicator"]: r["flag"] for r in rows} == marked, sel.kind
    # Unfiltered, nothing selected is still nothing: the catalogue answers it.
    assert await hq.readings("1", query.Selection(), window, limit=5) == []
    assert await hq.readings("2", query.Selection(), window, limit=5, flagged_only=True) == []


async def test_flagged_only_reads_past_the_cap_and_never_answers_now_with_then(database):
    """Two ways a filter in the wrong place answers wrong: after the
    per-indicator cap, a series whose newest readings are in range has never
    been out of it; before the newest reading is picked, `latest` reports a
    cholesterol that is back in range as out of range today (#480)."""
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery

    def draft(name, value, day):
        return observations.Draft(name_text=name, value_text=value, unit_text="mmol/L", ref_text="1.0-3.0",
                                  observed_start=datetime(2026, 1, day, tzinfo=UTC))

    report = await observations.ingest("1", [
        *(draft("Synthetic recovered", "9.0" if day <= 2 else "2.0", day) for day in range(1, 8)),
        draft("Synthetic risen", "2.0", 1), draft("Synthetic risen", "8.0", 2),
        draft("Synthetic steady", "2.0", 1),
    ], observations.Provenance("lab-report", "file", "th_files:synthetic-cap"), user_tz="UTC")
    assert report.inserted == 10

    service = HealthIndicatorsService(PostgresHealthQuery(), row_cap=3)
    user = {"user_id": "1"}
    now = await service.envelope(user, view="latest", flagged_only=True)
    assert [(r["indicator"], r["value"], r["flag"]) for r in now.data] == [("Synthetic risen", "8.0", "high")]

    ever = await service.envelope(user, view="raw", flagged_only=True)
    assert [(r["indicator"], r["date"]) for r in ever.data] == [
        ("Synthetic recovered", "2026-01-02"), ("Synthetic recovered", "2026-01-01"), ("Synthetic risen", "2026-01-02")]
    # `total` counts flagged readings, so an answer that holds them all is not cut.
    assert {r["indicator"]: r["total"] for r in ever.data} == {"Synthetic recovered": 2, "Synthetic risen": 1}
    assert not ever.meta.truncated

    none = await service.envelope(user, indicators=["Synthetic steady"], flagged_only=True)
    assert none.data == [] and any(a.startswith("0 readings have a flag among Synthetic steady (1 from")
                                   for a in none.assumptions)
    quiet = await service.envelope(user, view="latest", flagged_only=True, start="2026-01-03", end="2026-01-07")
    assert quiet.data == [] and any("among the 1 measured indicator(s) on file between 2026-01-03 and 2026-01-07" in a
                                    for a in quiet.assumptions)


async def test_an_empty_window_with_clock_times_does_not_answer_for_the_whole_day(database):
    """The readings an empty answer counts are the whole day's. Printed with
    the window's days alone, a glucose out of range at 08:00 and an empty
    10:00 to 11:00 said that 0 of that day's 2 readings had a flag."""
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery

    report = await observations.ingest("1", [
        observations.Draft(name_text="Synthetic glucose", value_text=value, unit_text="mmol/L", ref_text="3.9-6.1",
                           observed_start=datetime(2026, 1, 3, hour, tzinfo=UTC))
        for value, hour in (("9.5", 8), ("5.0", 20))
    ], observations.Provenance("lab-report", "file", "th_files:synthetic-hours"), user_tz="UTC")
    assert report.inserted == 2

    service, user = HealthIndicatorsService(PostgresHealthQuery()), {"user_id": "1"}
    hours = {"start": "2026-01-03T10:00", "end": "2026-01-03T11:00"}
    span = "between 2026-01-03T10:00 and 2026-01-03T11:00"
    for args in ({"indicators": ["Synthetic glucose"], "flagged_only": True}, {"flagged_only": True}):
        empty = await service.envelope(user, **args, **hours)
        assert empty.data == [] and empty.assumptions[0].startswith(f"0 readings have a flag {span}. "), args
        assert "a reading outside those hours was not checked for a flag" in empty.assumptions[0]
    plain = await service.envelope(user, indicators=["Synthetic glucose"], **hours)
    assert plain.data == [] and plain.assumptions[0].startswith(f"0 readings {span}. ")
    [found] = (await service.envelope(user, flagged_only=True, start="2026-01-03T07:00", end="2026-01-03T11:00")).data
    assert (found["value"], found["flag"]) == ("9.5", "high")


async def test_stats_and_trend_say_when_a_series_prints_more_than_one_range(database):
    """Public feedback: a trend across hospitals can ignore differing
    reference ranges, the same value in range at one and out of it at
    another, with nothing saying so. Two readings of one analyte, the same
    value, from two "hospitals" whose printed ranges disagree: `readings`
    already judges each against its OWN range (`_flag_of`), but `stats` and
    `trend` combine both into one average, one count-in-range, one trend
    point, and said nothing about the mismatch before `ranges_differ`
    (`PostgresHealthQuery.ranges_differ`, merged into both)."""
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    drafts = [
        observations.Draft(name_text="Synthetic creatinine", value_text="1.1", unit_text="mg/dL",
                           ref_text="0.6-1.2", observed_start=datetime(2026, 1, 1, tzinfo=UTC)),
        observations.Draft(name_text="Synthetic creatinine", value_text="1.1", unit_text="mg/dL",
                           ref_text="0.7-1.0", observed_start=datetime(2026, 1, 2, tzinfo=UTC)),
        # A control with one range throughout: `ranges_differ` must stay False.
        observations.Draft(name_text="Synthetic potassium", value_text="4.2", unit_text="mmol/L",
                           ref_text="3.5-5.5", observed_start=datetime(2026, 1, 1, tzinfo=UTC)),
    ]
    report = await observations.ingest("1", drafts, observations.Provenance(
        modality="lab-report", source_kind="file", source_ref="th_files:synthetic-two-hospitals"), user_tz="UTC")
    assert report.inserted == len(drafts)

    hq = PostgresHealthQuery(reported=False)
    window = query.Window(0, 0, "UTC")
    sel = query.Selection(indicators=("Synthetic creatinine",))

    readings = await hq.readings("1", sel, window, limit=10)
    assert {r["ref"]: r["flag"] for r in readings} == {"0.6-1.2": "", "0.7-1.0": "high"}

    [stats] = await hq.stats("1", sel, window)
    assert stats["ranges_differ"] is True
    [potassium_stats] = await hq.stats("1", query.Selection(indicators=("Synthetic potassium",)), window)
    assert potassium_stats["ranges_differ"] is False

    differs = await hq.ranges_differ("1", [readings[0]["series"], potassium_stats["series"]], window)
    assert differs == {readings[0]["series"]: True, potassium_stats["series"]: False}

    service = HealthIndicatorsService(hq, outside_note=False)
    trend = await service.envelope({"user_id": "1"}, indicators=["Synthetic creatinine"], view="trend")
    assert trend.data[0]["ranges_differ"] is True
    no_control = await service.envelope({"user_id": "1"}, indicators=["Synthetic potassium"], view="trend")
    assert no_control.data[0]["ranges_differ"] is False


async def test_a_dated_answer_reads_the_record_once_and_names_any_series_it_cuts(database, monkeypatch):
    """A dated answer read the record's names twice and its whole catalogue
    once, only to say what the window left out, and the catalogue stops at
    `CATALOG_MAX` names: a series sorted past it was cut without a word."""
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService
    from mirobody.collect import observations
    from mirobody.collect import query as reader

    monkeypatch.setitem(reader.PostgresHealthQuery.catalog.__kwdefaults__, "cap", 3)
    drafts = [observations.Draft(name_text=name, value_text=value, unit_text="kg", ref_text=ref,
                                 observed_start=datetime(2026, month, 1, tzinfo=UTC))
              for name in ("Aqueduct", "Bobbin", "Cornice", "Drizzle", "Zephyr")
              for month, value, ref in ((1, "4", "1-5"), (3, "6", "1-7"), (4, "5", "1-7"))]
    report = await observations.ingest("1", drafts, observations.Provenance(
        modality="lab-report", source_kind="file", source_ref="th_files:synthetic-window"), user_tz="UTC")
    assert report.inserted == len(drafts)

    statements = []
    read = reader.execute_query

    async def recorded(sql, *args, **kwargs):
        statements.append(sql)
        return await read(sql, *args, **kwargs)

    monkeypatch.setattr(reader, "execute_query", recorded)
    service = HealthIndicatorsService(reader.PostgresHealthQuery())
    for view in ("stats", "trend", "day"):
        statements.clear()
        answer = await service.envelope({"user_id": "1"}, keywords=["Zephyr"], view=view,
                                        start="2026-03-01", end="2026-03-31")
        assert [r["indicator"] for r in answer.data] == ["Zephyr"]
        assert any("leaves out readings of Zephyr (from 2026-01-01, until 2026-04-01)" in a
                   for a in answer.assumptions), view
        assert not any("record_days" in row for row in answer.data), view
        assert sum("GROUP BY o.series_id, o.name_text" in sql for sql in statements) == 1, view
        assert not any("AS latest_value" in sql for sql in statements), view

    # The whole record prints two ranges, one month only one.
    [whole] = (await service.envelope({"user_id": "1"}, indicators=["Zephyr"], view="stats")).data
    [month] = (await service.envelope({"user_id": "1"}, indicators=["Zephyr"], view="stats",
                                      start="2026-03-01", end="2026-03-31")).data
    assert (whole["ranges_differ"], month["ranges_differ"]) == (True, False)


async def test_the_newest_reading_is_found_without_sorting_the_series(database):
    """`latest`, a day's reading, a statistic's first and last and a series'
    unit label were each the head of a sorted list of every reading. They are
    now one row fetched by its place in time, so the ties and the edges the
    sort decided are pinned here: the later id at one instant, the elected
    reading of a day over a later one, and the newest day inside the window."""
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    def at(month, day, hour=0):
        return datetime(2026, month, day, hour, tzinfo=UTC)

    printed = [(at(1, 5), "70", "kg"), (at(1, 5, 9), "71", "kg"), (at(2, 7, 8), "72", "kg"), (at(2, 7, 20), "74", "kg"),
               (at(3, 9), "75", "kg"), (at(3, 9), "76", "KG")]
    report = await observations.ingest("1", [
        observations.Draft(name_text="Zephyr", value_text=value, unit_text=unit, observed_start=when,
                           source_record_id=f"r{ix}")
        for ix, (when, value, unit) in enumerate(printed)
    ], observations.Provenance("device-sensed", "device", "synthetic-order"), user_tz="UTC")
    assert report.inserted == len(printed)
    rows = await database("SELECT id, series_id, value_text FROM v_observation ORDER BY id", log_sql=False)
    [series_id] = {r["series_id"] for r in rows}
    elected = next(r["id"] for r in rows if r["value_text"] == "72")
    await database("INSERT INTO th_day_authority(user_id,series_id,local_date,observation_id,rule,candidates)"
                   " VALUES ('1',:sid,'2026-02-07',:id,'synthetic',2)", {"sid": series_id, "id": elected}, log_sql=False)

    hq, sel, tz = PostgresHealthQuery(), query.Selection(indicators=("Zephyr",)), "UTC"

    def days(start, end):
        return query.resolve_window(tz, start=start, end=end, hours=1, now=datetime(2026, 12, 28, tzinfo=UTC))

    whole = query.Window(0, 0, tz)
    for window, value in ((whole, "76"), (days("2026-01-01", "2026-12-28"), "76"), (days("2026-01-01", "2026-03-08"), "72"),
                          (days("2026-01-01", "2026-01-31"), "71")):
        [latest] = await hq.latest("1", sel, window)
        assert latest["value"] == value
        assert latest["record_days"] == ("2026-01-05", "2026-03-09")
    assert await hq.latest("1", sel, days("2026-04-01", "2026-04-30")) == []

    assert [(r["period"], r["avg"]) for r in await hq.buckets("1", sel, whole, resolution="day", limit=9)] == [
        ("2026-01-05", 71), ("2026-02-07", 72), ("2026-03-09", 76)]
    [stats] = await hq.stats("1", sel, whole)
    assert (stats["first"], stats["last"], stats["count"], stats["unit"]) == ("70", "76", 5, "KG")
    assert (stats["first_date"], stats["last_date"]) == ("2026-01-05", "2026-03-09")
    [listed] = await hq.catalog("1", None)
    assert (listed["latest_value"], listed["count"], listed["last_date"]) == ("76", 6, "2026-03-09")


async def test_a_library_listing_decrypts_no_document(database, monkeypatch):
    """`ls` and a read of one file decrypted the text of all 200 files. Only a
    type a genotype export could hide in is opened to list it, and a read opens
    its own file."""
    from mirobody.agent.filesystem import files_backend

    genotype = "# rsid\tchromosome\tposition\tgenotype\nrs1000000001\t1\t100\tAA\nrs1000000002\t1\t200\tAG\n"
    files = [("a.pdf", "application/pdf", "LDL 3.1 mmol/L"), ("b.pdf", "application/pdf", "HDL 1.2 mmol/L"),
             ("notes.txt", "text/plain", "slept badly"), ("raw.txt", "text/plain", genotype)]
    for name, mime, text in files:
        await database("INSERT INTO th_files(user_id,file_name,file_key,file_type,original_text,text_length,created_source)"
                       " VALUES ('1',:name,:name,:mime,:text,:size,'test')",
                       {"name": name, "mime": mime, "text": text, "size": len(text)}, log_sql=False)
    opened = []
    texts = files_backend.ThFilesBackend._texts

    async def recorded(self, keys):
        opened.extend(keys)
        return await texts(self, keys)

    monkeypatch.setattr(files_backend.ThFilesBackend, "_texts", recorded)
    library = files_backend.ThFilesBackend(user_id="1", scope="library")
    listed = (await library.als("/")).entries
    assert [(e["path"], e["size"]) for e in listed] == [("/a.pdf", 14), ("/b.pdf", 14), ("/notes.txt", 11)]
    assert sorted(opened) == ["notes.txt", "raw.txt"]
    opened.clear()
    assert (await library.aread("/a.pdf")).file_data["content"] == "LDL 3.1 mmol/L"
    assert "b.pdf" not in opened
    assert {m["path"] for m in (await library.agrep("mmol")).matches} == {"/a.pdf", "/b.pdf"}
    assert (await files_backend.ThFilesBackend(user_id="2", scope="library")._texts(["a.pdf"])) == {}


@pytest.mark.parametrize("which", ["conversations", "accounts"])
async def test_a_pool_survives_a_database_restart(database, monkeypatch, which):
    """After a PostgreSQL restart every pooled connection is dead. The
    conversation pool handed them out, so as many messages failed; checked one
    at a time, five of them outlast the 5 s a message waits."""
    from sqlalchemy.engine import make_url

    from mirobody.agent import checkpointer
    from mirobody.kernel.infra import config
    from mirobody.kernel.infra.config.postgresql import PostgreSQLConfig

    url = make_url(DSN)
    pg = PostgreSQLConfig(url.username, url.password, url.database, url.host, url.port or 5432, minconn=5, maxconn=10)
    monkeypatch.setattr(config, "global_config", lambda: SimpleNamespace(get_postgresql=lambda: pg))
    pool = checkpointer._build_pool() if which == "conversations" else await pg.get_async_pool()
    await pool.open()
    try:
        held = [await pool.getconn() for _ in range(5)]
        pids = [conn.info.backend_pid for conn in held]
        for conn in held:
            await pool.putconn(conn)
        # Waits for each to be gone, up to 5 s.
        await database("SELECT pg_terminate_backend(pid, 5000) FROM unnest(CAST(:pids AS int[])) AS pid",
                       {"pids": pids}, log_sql=False)
        async with pool.connection(timeout=5) as conn:
            cur = await conn.execute("SELECT 1 AS one")
            assert await cur.fetchone()
            assert conn.info.backend_pid not in pids
    finally:
        await pool.close()


async def test_an_open_question_is_seen_without_loading_the_conversation(database, monkeypatch):
    """Every message loaded its whole conversation twice, the first time only
    to learn that no question was waiting for it."""
    from langchain_core.messages import AIMessage, HumanMessage
    from langgraph.checkpoint.memory import InMemorySaver
    from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
    from langgraph.graph import START, MessagesState, StateGraph
    from langgraph.types import Command, interrupt

    from mirobody.agent import hitl
    from mirobody.agent.checkpointer import may_be_paused

    def answer(state):
        if state["messages"][-1].content != "ask me":
            return {"messages": [AIMessage("ok")]}
        return {"messages": [AIMessage(f"you said {interrupt({'question': 'which?'})}")]}

    graph = StateGraph(MessagesState)
    graph.add_node("answer", answer)
    graph.add_edge(START, "answer")
    [row] = await database("SELECT current_schema() AS s", log_sql=False)
    from psycopg_pool import AsyncConnectionPool
    from sqlalchemy.engine import make_url
    async with AsyncConnectionPool(make_url(DSN).set(drivername="postgresql").render_as_string(hide_password=False),
                                   kwargs={"options": f"-c search_path={row['s']}", "autocommit": True},
                                   min_size=1, open=False) as pool:
        saver = AsyncPostgresSaver(pool)
        await saver.setup()
        agent = graph.compile(checkpointer=saver)
        config = {"configurable": {"thread_id": "1:synthetic"}}
        reply = [{"role": "user", "content": "the second"}]
        loads = AsyncMock(side_effect=agent.aget_state)
        monkeypatch.setattr(type(agent), "aget_state", loads)

        assert await hitl.pending_answer(agent, config, reply) is None
        await agent.ainvoke({"messages": [HumanMessage("hello")]}, config)
        assert await hitl.pending_answer(agent, config, reply) is None
        loads.assert_not_called()

        await agent.ainvoke({"messages": [HumanMessage("ask me")]}, config)
        assert await may_be_paused(saver, "1:synthetic")
        assert not await may_be_paused(saver, "2:synthetic")
        assert await hitl.pending_answer(agent, config, reply) == "the second"
        await agent.ainvoke(Command(resume="the second"), config)
        loads.reset_mock()
        assert await hitl.pending_answer(agent, config, reply) is None
        loads.assert_not_called()
    assert await may_be_paused(InMemorySaver(), "1:synthetic")


@pytest.mark.parametrize("values", [("1", "2", "9"), ("1", "3"), ("0",), ("4", "4")])
async def test_median_and_sample_spread_use_every_numeric_reading(database, values):
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    drafts = [observations.Draft(name_text="Synthetic spread", value_text=value, unit_text="kg",
                                observed_start=datetime(2026, 1, day, tzinfo=UTC))
              for day, value in enumerate(values, start=1)]
    report = await observations.ingest("1", drafts, observations.Provenance(
        modality="lab-report", source_kind="file", source_ref="th_files:synthetic-spread"), user_tz="UTC")
    assert report.inserted == len(values)
    [stats] = await PostgresHealthQuery().stats(
        "1", query.Selection(indicators=("Synthetic spread",)), query.Window(0, 0, "UTC"))
    numbers = [float(value) for value in values]
    assert stats["count"] == stats["numeric_count"] == len(values)
    assert stats["median"] == pytest.approx(statistics.median(numbers))
    assert stats["unit"] == "kg" and not stats["mixed_units"]
    if len(numbers) == 1:
        assert stats["stddev"] is None
    else:
        assert stats["stddev"] == pytest.approx(statistics.stdev(numbers))


async def test_a_reading_of_exactly_one_enters_the_statistics(database):
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel.resolver import resolve_reading
    from mirobody.kernel import query
    from mirobody.kernel.req_ctx import set_req_ctx

    drafts = [observations.Draft(name_text="Glucose", value_text=value, unit_text="mmol/L",
                                 observed_start=datetime(2026, 1, day, tzinfo=UTC))
              for value, day in (("1", 1), ("2", 2), ("3", 3))]
    await observations.ingest("1", drafts, observations.Provenance(modality="lab-report", source_kind="file",
                                                                   source_ref="th_files:synthetic-unity"), user_tz="UTC")
    selection = query.Selection(indicators=(resolve_reading("Glucose", "2", "mmol/L").loinc,))
    # `1` read as the UCUM unity unit: the count kept it and the mean, 2.5, did not.
    with set_req_ctx({"language": "zh-CN"}):
        [stats] = await PostgresHealthQuery().stats("1", selection, query.Window(0, 0, "UTC"))
    assert (stats["count"], stats["avg"], stats["min"]) == (3, pytest.approx(2.0), pytest.approx(1.0))
    assert stats["unit"] == "mmol/L"


async def test_confirmation_does_not_replace_an_existing_recognized_unit(database):
    from mirobody.collect import observations

    report = await observations.ingest("1", [observations.Draft(name_text="SyntheticUnlistedMarker",
        value_text="4.76", unit_text="mg/dL", observed_start=datetime(2026, 1, 1, tzinfo=UTC))],
        observations.Provenance(modality="lab-report", source_kind="file", source_ref="th_files:synthetic-unlisted"), user_tz="UTC")
    router = importlib.import_module("mirobody.server.routers.indicator_router")
    response = await router.confirm_code(router.CodeConfirmation(id=report.ids[0], code="14771-0", unit="mmol/L"), "1")
    assert response.code == 400
    rows = await database("SELECT id, unit_text FROM v_observation", log_sql=False)
    assert rows == [{"id": report.ids[0], "unit_text": "mg/dL"}]
    assert not await database("SELECT id FROM th_coding_alias", log_sql=False)


async def test_amendment_preserves_notes_unless_a_new_note_is_requested(database):
    from mirobody.collect import observations

    report = await _write_glucose()
    original = report.ids[0]
    kept = await observations.amend("1", original, unit_text="mmol/L")
    rows = await database("SELECT decrypt_content(note_text) AS note FROM v_observation WHERE id=:id",
                          {"id": kept}, log_sql=False)
    assert rows[0]["note"] == "synthetic printed timing context"
    cleared = await observations.amend("1", kept, note="")
    assert cleared != kept
    rows = await database("SELECT decrypt_content(note_text) AS note FROM v_observation WHERE id=:id",
                          {"id": cleared}, log_sql=False)
    assert rows[0]["note"] is None


async def test_a_report_with_a_row_stored_without_a_name_can_still_be_redated(database):
    """A row named a lone `：` was stored before the no-name gate read the
    folded key (#235). Re-dating its report amended it, the amendment raised
    `no-name`, and the report was left half moved with its date unsaved on
    every retry. That row now keeps its time and is counted neither moved nor
    skipped, the count the Data page words as "already had a reading that
    day"; a future date still fails."""
    from mirobody.collect import observations
    from mirobody.kernel import quality

    source = "th_files:synthetic-redate"
    first = datetime(2026, 1, 1, tzinfo=UTC)
    report = await observations.ingest("1", [
        observations.Draft(name_text="FPG", value_text="5.0", unit_text="mmol/L", observed_start=first),
        observations.Draft(name_text="UA", value_text="420", unit_text="umol/L", observed_start=first),
        observations.Draft(name_text="TC", value_text="4.5", unit_text="mmol/L", observed_start=first),
    ], observations.Provenance(modality="lab-report", source_kind="file", source_ref=source), user_tz="UTC")
    nameless = report.ids[1]
    # What the write path stored for `：` before the gate: the text, and a key of "".
    await database("UPDATE th_observation SET name_text='：', name_key='', local_key='|umol/L' WHERE id=:id",
                   {"id": nameless}, log_sql=False)

    with pytest.raises(observations.Rejected) as refused:
        await observations.redate("1", source, datetime(2100, 1, 1, tzinfo=UTC), user_tz="UTC")
    assert refused.value.reason == quality.ERR_IMPOSSIBLE_TIME_RANGE

    assert await observations.redate("1", source, datetime(2026, 2, 1, tzinfo=UTC), user_tz="UTC") == (2, 0)
    rows = await database("SELECT name_text, observed_start FROM v_observation WHERE source_ref=:source",
                          {"source": source}, log_sql=False)
    dates = {r["name_text"]: r["observed_start"].date().isoformat() for r in rows}
    assert dates == {"FPG": "2026-02-01", "TC": "2026-02-01", "：": "2026-01-01"}


async def test_reuploading_the_same_report_does_not_duplicate_its_readings(database):
    """A tester reported the app "automatically removing duplicate scanned
    pages" on a re-upload, with no reproduction given; this pins what the
    identity index actually does, so the claim can be checked rather than
    just repeated. `ingest()`'s default policy is `ON_CONFLICT_SKIP`: a
    second batch with the same user, readings, time and `source_ref` (the
    file key) collides on the identity index's unique constraint and is
    counted `skipped`, not written again."""
    from mirobody.collect import observations

    at = datetime(2026, 1, 1, tzinfo=UTC)
    drafts = [
        observations.Draft(name_text="Total Cholesterol", value_text="4.50", unit_text="mmol/L", observed_start=at),
        observations.Draft(name_text="LDL", value_text="2.40", unit_text="mmol/L", observed_start=at),
        observations.Draft(name_text="HDL", value_text="1.30", unit_text="mmol/L", observed_start=at),
    ]
    source = observations.Provenance("lab-report", "file", "th_files:synthetic-reupload")

    first = await observations.ingest("1", drafts, source, user_tz="UTC")
    assert first.inserted == 3 and first.skipped == 0
    assert first.outcomes == [observations.OUTCOME_INSERTED] * 3

    # The same report, uploaded a second time: identical drafts, identical
    # provenance, same `source_ref` and nothing corrected in between.
    second = await observations.ingest("1", drafts, source, user_tz="UTC")
    assert second.inserted == 0 and second.skipped == 3
    assert second.outcomes == [observations.OUTCOME_SKIPPED] * 3

    rows = await database("SELECT name_text FROM v_observation WHERE source_ref=:source",
                          {"source": "th_files:synthetic-reupload"}, log_sql=False)
    assert sorted(r["name_text"] for r in rows) == ["HDL", "LDL", "Total Cholesterol"]


async def test_recode_refreshes_a_comparison_pair_written_under_older_unit_rules(database):
    """#382 cause 4: a row's `value_canonical`/`unit_canonical` is computed
    when it is written, and `recode` compared only the code, series and
    decision, so a pair from before a molar mass or a factor changed stayed
    stale for good. Statistics converted a row only when its stored pair was
    in the series' base, so the stale row dropped out of every figure; since
    #390 they convert the printed number and count it either way, and the
    pair, which the day election still reads, is refreshed by `recode`. The
    stale row here is the one a mg/dL glucose got before glucose's molar mass
    bridged it: `(0.95, "g/L")`."""
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    prov = observations.Provenance(modality="lab-report", source_kind="file", source_ref="th_files:synthetic-pair")
    report = await observations.ingest("1", [
        observations.Draft(name_text="Glucose", value_text="95", unit_text="mg/dL",
                           observed_start=datetime(2026, 1, 1, tzinfo=UTC)),
        observations.Draft(name_text="Glucose", value_text="5.5", unit_text="mmol/L",
                           observed_start=datetime(2026, 1, 2, tzinfo=UTC)),
    ], prov, user_tz="UTC")
    assert report.inserted == 2
    await database("UPDATE th_coding_current SET value_canonical = 0.95, unit_canonical = 'g/L' "
                   "WHERE observation_id = :id", {"id": report.ids[0]}, log_sql=False)
    selection, window = query.Selection(indicators=("2339-0",)), query.Window(0, 0, "UTC")
    [stale] = await PostgresHealthQuery().stats("1", selection, window)
    assert stale["count"] == 2 and stale["unconverted"] == 0

    replay = await observations.recode("1")
    assert (replay.scanned, replay.changed, replay.pairs_changed) == (2, 1, 1)
    history = await database("SELECT cause, unit_canonical FROM th_coding_history WHERE observation_id = :id "
                             "ORDER BY coded_at DESC LIMIT 1", {"id": report.ids[0]}, log_sql=False)
    assert history[0]["cause"] == observations.CAUSE_RECODE_UNITS
    assert history[0]["unit_canonical"] == "mol/L"
    [fresh] = await PostgresHealthQuery().stats("1", selection, window)
    assert fresh["count"] == 2 and fresh["unconverted"] == 0
    assert (fresh["unit"], fresh["avg"]) == ("mg/dL", pytest.approx(stale["avg"]))
    assert fresh["avg"] == pytest.approx((95 + 5.5 * 18.016) / 2, rel=1e-4)
    assert (await observations.recode("1")).changed == 0


async def test_capillary_glucose_in_three_units_is_one_statistic_after_recode(database):
    """#382's reproduction. Capillary glucose (32016-8 by mass, 14743-9 by
    moles) had no molar mass, so 95 mg/dL and 0.99 g/L were stored as g/L
    pairs and only the mmol/L reading entered a statistic. The analyte table
    now bridges every glucose code, and statistics convert each reading's
    printed number (#390), so a row written before counts at once; `recode`
    still refreshes its stored pair, which the day election reads."""
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    prov = observations.Provenance(modality="lab-report", source_kind="file", source_ref="th_files:synthetic-bldc")
    written = await observations.ingest("1", [
        observations.Draft(name_text="毛细血管血糖", value_text=value, unit_text=unit,
                           observed_start=datetime(2026, 1, day, tzinfo=UTC))
        for day, value, unit in ((1, "95", "mg/dL"), (2, "0.99", "g/L"), (3, "5.5", "mmol/L"))
    ], prov, user_tz="UTC")
    assert written.inserted == 3
    # The pairs main wrote before the analyte table: grams per litre.
    for row_id, grams in zip(written.ids[:2], (0.95, 0.99), strict=True):
        await database("UPDATE th_coding_current SET value_canonical = :v, unit_canonical = 'g/L' "
                       "WHERE observation_id = :id", {"v": grams, "id": row_id}, log_sql=False)
    selection, window = query.Selection(indicators=("32016-8",)), query.Window(0, 0, "UTC")
    [before] = await PostgresHealthQuery().stats("1", selection, window)
    assert before["count"] == 3 and before["unconverted"] == 0

    replay = await observations.recode("1")
    assert (replay.changed, replay.pairs_changed) == (2, 2)
    await observations.ingest("1", [observations.Draft(name_text="毛细血管血糖", value_text="100", unit_text="mg/dL",
                                                       observed_start=datetime(2026, 1, 4, tzinfo=UTC))],
                              prov, user_tz="UTC")
    [after] = await PostgresHealthQuery().stats("1", selection, window)
    assert after["count"] == 4 and after["unconverted"] == 0
    in_mmol = [95 / 18.016, 0.99 * 1000 / 180.16, 5.5, 100 / 18.016]
    assert after["unit"] == "mg/dL"
    assert after["avg"] == pytest.approx(statistics.fmean(in_mmol) * 18.016, rel=1e-4)
    assert (await observations.recode("1")).changed == 0


async def test_one_reading_is_one_number_in_every_view_whatever_its_stored_pair_says(database):
    """#390: statistics used to read a row's stored comparison pair and the raw
    rows its printed number, so a pair written under older rules made one
    reading two numbers. A BUN of 14 mg/dL whose pair was computed with urea's
    molar mass (60.06, not urea nitrogen's 28.02) read 2.33 mmol/L in a
    statistic and 5.00 in the row beside it. Every view now converts the
    printed number by today's rules, before any `recode`."""
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query
    from mirobody.kernel.req_ctx import set_req_ctx

    written = await observations.ingest("1", [
        observations.Draft(name_text="Urea nitrogen", value_text="14", unit_text="mg/dL",
                           observed_start=datetime(2026, 2, 1, tzinfo=UTC))],
        observations.Provenance("lab-report", "file", "th_files:synthetic-bun"), user_tz="UTC")
    assert written.inserted == 1
    [row] = await database("SELECT code FROM v_observation", log_sql=False)
    assert row["code"] == "3094-0"
    await database("UPDATE th_coding_current SET value_canonical = :v, unit_canonical = 'mol/L' "
                   "WHERE observation_id = :id", {"v": 14 * 10 / 60.06 / 1000, "id": written.ids[0]}, log_sql=False)

    reader, selection, window = PostgresHealthQuery(), query.Selection(indicators=("3094-0",)), query.Window(0, 0, "UTC")
    in_mmol = 14 * 10 / 28.02
    with set_req_ctx({"language": "zh-CN"}):
        [stats] = await reader.stats("1", selection, window)
        [latest] = await reader.latest("1", selection, window)
        [month] = await reader.buckets("1", selection, window, resolution="month", limit=12)
        raw = await reader.readings("1", selection, window, limit=10)
    assert (stats["unit"], latest["unit"], month["unit"]) == ("mmol/L",) * 3
    assert f"{in_mmol:.2f}" == "5.00" and stats["unconverted"] == 0
    assert (latest["value"], [r["value"] for r in raw]) == ("5.00", ["5.00"])
    assert (stats["avg"], stats["min"], stats["max"], stats["first"], stats["last"], month["avg"]) == (
        5.0, 5.0, 5.0, "5.00", "5.00", 5.0)


async def test_a_converted_reading_counts_as_the_number_it_is_shown_as(database):
    """The 1.6.4 release e2e: 69.2 kg read in lb was 153 in a raw row and in
    `latest`, written with the figures its report printed, and 152.56 as the
    mean of its day, the only reading in it. Every statistic now reads the
    number a reading is shown as, so a day of one reading is that reading,
    and a mean is the mean of the numbers on the page."""
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query
    from mirobody.kernel.req_ctx import set_req_ctx

    for value, hour in (("69.2", 8), ("70.0", 20), ("71.4", 32)):
        await observations.ingest("1", [
            observations.Draft(name_text="Body weight", value_text=value, unit_text="kg",
                               observed_start=datetime(2026, 9, 14, tzinfo=UTC) + timedelta(hours=hour))],
            observations.Provenance("lab-report", "file", f"th_files:synthetic-scale-{value}"), user_tz="UTC")

    def day(iso):
        start = datetime.fromisoformat(iso).replace(tzinfo=UTC)
        return query.Window(int(start.timestamp() * 1000), int((start + timedelta(days=1)).timestamp() * 1000),
                            "UTC", iso, iso)

    reader, selection = PostgresHealthQuery(), query.Selection(indicators=("29463-7",))
    with set_req_ctx({"language": "en"}):
        [latest] = await reader.latest("1", selection, day("2026-09-15"))
        [bucket] = await reader.buckets("1", selection, day("2026-09-15"), resolution="day", limit=5)
        [hour] = await reader.buckets("1", selection, day("2026-09-15"), resolution="hour", limit=5)
        [alone] = await reader.stats("1", selection, day("2026-09-15"))
        [two] = await reader.stats("1", selection, day("2026-09-14"))
        raw = await reader.readings("1", selection, query.Window(0, 0, "UTC"), limit=10)
    assert (latest["unit"], latest["value"], [r["value"] for r in raw]) == ("lb", "157", ["157", "154", "153"])
    assert (bucket["avg"], bucket["min"], bucket["max"], hour["avg"]) == (157.0,) * 4
    assert (alone["avg"], alone["min"], alone["max"], alone["first"], alone["last"]) == (
        157.0, 157.0, 157.0, "157", "157")
    assert (two["avg"], two["min"], two["max"], two["first"], two["last"]) == (153.5, 153.0, 154.0, "153", "154")


async def test_sql_writes_a_converted_reading_as_the_raw_row_does(database):
    """`_VALUE_STD` and `_like` are one rule in two languages: the figures a
    reading printed, a decoder's storage zeros not counted, and a half away
    from zero. 1.25 in is 3.175 cm, a tie that a float formats as 3.17 or
    3.18 depending on its last binary digit."""
    from mirobody.collect.query import (
        _SERIES_UNIT_JOIN, _VALUE_STD, SeriesUnit, _convert, _like, _line, _unit_params,
    )

    cases = {
        "cm": ("[in_i]", ["1.25", "70", "0.5", "12.345"]),
        "[lb_av]": ("kg", ["69.2", "70.0", "0.25", "100", "3"]),
        "mmol/L": ("mg/dL", ["98", "100", "212", "5", "0.9"]),
        "Cel": ("[degF]", ["98.6", "32", "-40", "0", "100.4"]),
        "h": ("ms", ["25200000", "25200000.0", "24533700", "36000000", "5400000"]),
    }
    found = {}
    rows = []
    for target, (unit, values) in cases.items():
        sid = f"series:{target}"
        line = _line(unit, target, "2345-7" if unit == "mg/dL" else "")
        found[sid] = SeriesUnit(target, target, {unit: line, target: (1, 1, 0.0)},
                                from_storage="ms" if unit == "ms" else "")
        rows += [(sid, unit, v, line, unit == "ms") for v in values]
    params = {**_unit_params(found), "o_sid": [r[0] for r in rows], "o_unit": [r[1] for r in rows],
              "o_text": [r[2] for r in rows], "o_num": [r[2] for r in rows]}
    got = await database(
        f"""SELECT o.series_id, o.value_text, {_VALUE_STD}
              FROM unnest(CAST(:o_sid AS text[]), CAST(:o_unit AS text[]), CAST(:o_text AS text[]),
                          CAST(:o_num AS numeric[])) AS o(series_id, unit_ucum, value_text, value_num)
                   {_SERIES_UNIT_JOIN}""",
        params, log_sql=False)
    in_sql = {(r["series_id"], r["value_text"]): r["value_std"] for r in got}
    in_python = {(sid, text): float(_like(_convert(line, float(text)), text, stored=stored))
                 for sid, _, text, line, stored in rows}
    assert in_sql == in_python
    assert (in_sql[("series:cm", "1.25")], in_sql[("series:h", "25200000")], in_sql[("series:Cel", "98.6")]) == (
        3.18, 7.0, 37.0)


async def test_a_findings_verbatim_check_is_stored_beside_it_and_read_back(database, monkeypatch):
    """#402/#405 end to end: the store checks each finding against the
    document's text, the writer keeps the verdict in `th_check_result`, and
    every read of the row carries it, a measurement's row never. An erase
    takes the check with the row, which no foreign key does."""
    from mirobody.agent.tools._render import render_compact
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService
    from mirobody.collect import observations
    from mirobody.collect.files.services import indicator_store
    from mirobody.collect.query import PostgresHealthQuery, export_row
    from mirobody.kernel.req_ctx import set_req_ctx

    monkeypatch.setattr(observations, "user_tz", AsyncMock(return_value="UTC"))
    printed = "Both kidneys are normal in size and echotexture. No calculus, mass or hydronephrosis is seen."
    text = f"ULTRASOUND REPORT\nKidneys: {printed}\nLiver: Mild diffuse fatty infiltration.\nGlucose 95 mg/dL"
    rows = [
        {"original_indicator": "Kidneys", "value": printed, "detection_method": "Imaging"},
        {"original_indicator": "Liver", "value": "Moderate diffuse fatty infiltration.", "detection_method": "Imaging"},
        {"original_indicator": "Glucose", "value": "95", "unit": "mg/dL", "detection_method": "laboratory"},
    ]
    report = await indicator_store.save_indicators_to_db("1", rows, datetime(2026, 11, 1, tzinfo=UTC), "extracted",
                                                         "synthetic-us.pdf", text=text)
    assert report.inserted == 3
    checks = await database("SELECT observation_id, verdict FROM th_check_result WHERE rule = :rule ORDER BY 1",
                            {"rule": observations.CHECK_VERBATIM}, log_sql=False)
    assert [c["verdict"] for c in checks] == ["pass", "fail"]

    reader = PostgresHealthQuery()
    page = await reader.records("1", kind="all")
    by_name = {r["name"]: r for r in page["rows"]}
    assert (by_name["Kidneys"]["verbatim"], by_name["Liver"]["verbatim"]) == (True, False)
    assert "verbatim" not in by_name["Glucose"]
    assert export_row(by_name["Liver"])["verbatim"] is False

    service = HealthIndicatorsService(PostgresHealthQuery(reported=False))
    with set_req_ctx({"language": "en"}):
        raw = await service.envelope({"user_id": "1"}, indicators=["Liver", "Kidneys", "Glucose"])
        latest = await service.envelope({"user_id": "1"}, indicators=["Liver"], view="latest")
    shown = {r["indicator"].split()[0]: r.get("verbatim") for r in raw.data}
    assert shown == {"Liver": False, "Kidneys": True, "Glucose": None}
    assert [r["verbatim"] for r in latest.data] == [False]
    assert any("transcribed=yes" in n and "Liver" in n and "Kidneys" not in n for n in raw.assumptions)
    assert "transcribed" in render_compact(raw)

    # The same file again: every row is a replay, and nothing is checked twice.
    again = await indicator_store.save_indicators_to_db("1", rows, datetime(2026, 11, 1, tzinfo=UTC), "extracted",
                                                        "synthetic-us.pdf", text=text)
    assert (again.inserted, again.skipped) == (0, 3)
    assert len(await database("SELECT 1 FROM th_check_result", log_sql=False)) == 2

    erased = await observations.erase("1", source_ref="th_files:synthetic-us.pdf")
    assert erased == 3
    assert await database("SELECT 1 FROM th_check_result", log_sql=False) == []


async def test_a_documents_second_reading_of_one_name_is_stored_not_skipped(database, monkeypatch):
    """#449, at the writer: every row of one file shared one identity per
    name and time, so the identity index kept the first and counted the rest
    as replays. The eye report's left eye (printed under the right eye's
    name, the side in the column), every keratometry round after the first,
    and a check-up's urine 白细胞 after its blood 白细胞 were each skipped
    while the upload said they were stored. Replaying the same extraction is
    still a replay, row for row, and a device batch keeps its own rule."""
    from mirobody.collect import observations
    from mirobody.collect.files.services import indicator_store

    monkeypatch.setattr(observations, "user_tz", AsyncMock(return_value="UTC"))
    rows = [
        {"original_indicator": "Comp. AL", "value": "23.47", "unit": "mm", "panel": "轴长值 OD | 右",
         "detection_method": "Physiological"},
        {"original_indicator": "Comp. AL", "value": "23.51", "unit": "mm", "panel": "轴长值 OS | 左",
         "detection_method": "Physiological"},
        {"original_indicator": "K1", "value": "41.36", "unit": "D", "panel": "角膜曲率值", "detection_method": "Physiological"},
        {"original_indicator": "K1", "value": "41.39", "unit": "D", "panel": "角膜曲率值", "detection_method": "Physiological"},
        {"original_indicator": "K1", "value": "41.33", "unit": "D", "panel": "角膜曲率值", "detection_method": "Physiological"},
        {"original_indicator": "白细胞", "value": "6.1", "unit": "10^9/L", "reference_range": "3.5-9.5",
         "panel": "血常规", "detection_method": "laboratory"},
        {"original_indicator": "白细胞", "value": "2", "unit": "/HP", "reference_range": "0-5",
         "panel": "尿常规", "detection_method": "laboratory"},
    ]
    at = datetime(2026, 11, 1, tzinfo=UTC)
    report = await indicator_store.save_indicators_to_db("1", rows, at, "extracted", "synthetic-eye.pdf")
    assert (report.inserted, report.skipped) == (7, 0)
    stored = await database(
        "SELECT id, value_text, panel_text, source_record_id FROM v_observation ORDER BY row_ix", log_sql=False)
    assert [(r["value_text"], r["source_record_id"]) for r in stored] == [
        ("23.47", None), ("23.51", "repeat:2"),
        ("41.36", None), ("41.39", "repeat:2"), ("41.33", "repeat:3"),
        ("6.1", None), ("2", "repeat:2"),
    ]

    again = await indicator_store.save_indicators_to_db("1", rows, at, "extracted", "synthetic-eye.pdf")
    assert (again.inserted, again.skipped) == (0, 7)

    # A correction keeps the row's place in its document: one visible row.
    left_eye = stored[1]["id"]
    assert await observations.amend("1", left_eye, value_text="23.52") not in (None, left_eye)
    visible = await database("SELECT value_text, source_record_id FROM v_observation WHERE name_text = 'Comp. AL' "
                             "ORDER BY value_text", log_sql=False)
    assert [(r["value_text"], r["source_record_id"]) for r in visible] == [("23.47", None), ("23.52", "repeat:2")]

    device = observations.Provenance("device-sensed", "device", "device:synthetic", vendor="synthetic")
    steps = [observations.Draft(name_text="steps", value_text="10", observed_start=at)] * 2
    sent = await observations.ingest("1", steps, device, user_tz="UTC")
    assert (sent.inserted, sent.skipped) == (1, 1)

    assert await observations.erase("1", source_ref="th_files:synthetic-eye.pdf") == 8


async def test_a_documents_copy_of_a_reading_is_still_a_replay(database):
    """Numbering every repeat would store twice what a summary page copies
    from a detail table; before #449 the identity index skipped the copy, and
    it still does. Two eyes with one value differ by the heading's side, and
    stay two."""
    from mirobody.collect import observations

    file = observations.Provenance("extracted", observations.SOURCE_FILE, "th_files:synthetic-copy.pdf")
    at = datetime(2026, 11, 1, tzinfo=UTC)

    def draft(name, value, unit, panel):
        return observations.Draft(name_text=name, value_text=value, unit_text=unit, panel_text=panel, observed_start=at)

    drafts = [
        draft("白细胞", "6.1", "10^9/L", "血常规"),
        draft("Comp. AL", "23.47", "mm", "轴长值 OD | 右"),
        draft("Comp. AL", "23.47", "mm", "轴长值 OS | 左"),
        draft("白细胞", "6.1", "10^9/L", "异常结果汇总"),
    ]
    report = await observations.ingest("1", drafts, file, user_tz="UTC")
    assert (report.inserted, report.skipped) == (3, 1)
    stored = await database("SELECT name_text, source_record_id FROM v_observation ORDER BY row_ix", log_sql=False)
    assert [(r["name_text"], r["source_record_id"]) for r in stored] == [
        ("白细胞", None), ("Comp. AL", None), ("Comp. AL", "repeat:2")]


async def test_each_eye_is_coded_to_its_own_series_and_a_recode_keeps_it(database, monkeypatch):
    """#449, from the stored row to its series: a side the heading prints
    picks the eye's code (64742-0 right, 66067-0 left), for a name the
    resolver answers and for a biometer's `K1` the heading scopes; a name
    with no side anywhere asks which, an uncoded name keeps one local series
    per eye, and a recode replays all of it from `panel_text`."""
    from mirobody.collect import observations
    from mirobody.collect.files.services import indicator_store

    monkeypatch.setattr(observations, "user_tz", AsyncMock(return_value="UTC"))
    rows = [
        {"original_indicator": "眼轴长度", "value": "23.47", "unit": "mm", "panel": "轴长值 OD | 右"},
        {"original_indicator": "眼轴长度", "value": "23.51", "unit": "mm", "panel": "轴长值 OS | 左"},
        {"original_indicator": "IOP OS", "value": "15", "unit": "mmHg", "panel": "眼压"},
        {"original_indicator": "K1", "value": "41.36", "unit": "D", "panel": "角膜曲率值 OD | 右"},
        {"original_indicator": "K1", "value": "41.39", "unit": "D", "panel": "角膜曲率值 OS | 左"},
        {"original_indicator": "AL", "value": "23.44", "unit": "mm", "panel": "轴长值 OD | 右"},
        {"original_indicator": "AL", "value": "23.52", "unit": "mm", "panel": "轴长值 OS | 左"},
        {"original_indicator": "眼轴长度", "value": "23.50", "unit": "mm", "panel": "生物测量"},
        {"original_indicator": "K1", "value": "41.30", "unit": "D", "panel": "角膜曲率值"},
    ]
    at = datetime(2026, 11, 1, tzinfo=UTC)
    report = await indicator_store.save_indicators_to_db("1", rows, at, "extracted", "synthetic-eye.pdf")
    assert (report.inserted, report.skipped) == (9, 0)
    stored = await database(
        "SELECT o.value_text, o.code, o.series_id, o.outcome, d.rule, o.reason FROM v_observation o "
        "JOIN th_coding_decision d USING (decision_id) ORDER BY o.row_ix", log_sql=False)
    codes = [(r["value_text"], r["code"]) for r in stored]
    assert codes == [("23.47", "64742-0"), ("23.51", "66067-0"), ("15", "79893-4"),
                     ("41.36", "28994-2"), ("41.39", "28996-7"), ("23.44", None), ("23.52", None),
                     ("23.50", None), ("41.30", None)]
    assert stored[3]["rule"] == stored[4]["rule"] == "panel:eye-biometry"
    right_al, left_al = stored[5], stored[6]
    assert right_al["series_id"] != left_al["series_id"]
    assert right_al["series_id"].endswith("|right") and left_al["series_id"].endswith("|left")
    for unsided in stored[7:]:
        assert (unsided["outcome"], unsided["reason"]) == ("needs-input", "side:unstated")

    replay = await observations.recode("1")
    assert replay.scanned == 9 and replay.changed == 0


async def test_a_recode_splits_the_eyes_of_a_row_written_before_the_side_was_keyed(database, monkeypatch):
    """A row written before `prepare` keyed the heading's side kept the
    heading in `panel_text` but filed both eyes' uncoded `AL` under one local
    series; a recode now reads the side from the heading, as a new upload of
    the page does."""
    from mirobody import standardize
    from mirobody.collect import observations
    from mirobody.collect.files.services import indicator_store

    monkeypatch.setattr(observations, "user_tz", AsyncMock(return_value="UTC"))
    at = datetime(2026, 11, 1, tzinfo=UTC)
    rows = [{"original_indicator": "AL", "value": "23.4", "unit": "mm", "panel": panel}
            for panel in ("轴长值 OD | 右", "轴长值 OS | 左")]
    with monkeypatch.context() as earlier:
        earlier.setattr(standardize, "heading_side", lambda name, panel: "")
        for i, row in enumerate(rows):
            await indicator_store.save_indicators_to_db("1", [row], at, "extracted", f"synthetic-old-{i}")
    merged = await database("SELECT series_id FROM v_observation ORDER BY id", log_sql=False)
    assert merged[0]["series_id"] == merged[1]["series_id"]

    await database("UPDATE th_coding_current SET release = 'synthetic-old'", log_sql=False)
    await observations.recode("1")
    for i, row in enumerate(rows):
        await indicator_store.save_indicators_to_db("1", [row], at, "extracted", f"synthetic-new-{i}")
    series_ids = [r["series_id"] for r in await database("SELECT series_id FROM v_observation ORDER BY id",
                                                         log_sql=False)]
    assert series_ids[:2] == series_ids[2:] == ["local:al|mm|right", "local:al|mm|left"]


async def test_a_batch_sweep_keeps_the_other_eye(database):
    """Two files of one batch, the first with both eyes measured alike and
    the second repeating the right eye: the sweep grouped by name, value and
    time and retracted the left eye as the right eye's copy. Only the second
    file's right eye is a copy."""
    from mirobody.collect import observations
    from mirobody.collect.files.services import indicator_store

    at = datetime(2026, 3, 1, 8, tzinfo=UTC)
    right = {"original_indicator": "眼轴长度", "value": "23.4", "unit": "mm", "panel": "轴长值 OD | 右"}
    left = {**right, "panel": "轴长值 OS | 左"}
    for i, rows in enumerate(([right, left], [right])):
        await _batch_file_row(database, file_key=f"synthetic-eyes-{i}", batch_id="synthetic-eyes")
        await indicator_store.save_indicators_to_db("1", rows, at, "extracted", f"synthetic-eyes-{i}")
    assert await observations.retract_batch_duplicates("1", "synthetic-eyes") == 1
    stored = await database("SELECT code, source_ref FROM v_observation ORDER BY id", log_sql=False)
    assert [(r["code"], r["source_ref"]) for r in stored] == [
        ("64742-0", "th_files:synthetic-eyes-0"), ("66067-0", "th_files:synthetic-eyes-0")]


async def test_a_right_eye_alias_does_not_recode_a_reading_of_both_eyes(database):
    """`Comp. AL` under `双眼生物测量` asked which eye; once a person
    confirmed `Comp. AL` as the right eye's 64742-0, recode moved it there,
    because the title's `眼` was read as `双侧`'s `侧` and lent no side."""
    from mirobody.collect import observations

    draft = observations.Draft(name_text="Comp. AL", value_text="23.47", unit_text="mm",
                               observed_start=datetime(2026, 3, 1, tzinfo=UTC), panel_text="双眼生物测量")
    file = observations.Provenance("lab-report", observations.SOURCE_FILE, "th_files:synthetic-both-eyes")
    assert (await observations.ingest("1", [draft], file, user_tz="UTC")).inserted == 1
    query = "SELECT name_key, unit_ucum, code, outcome FROM v_observation"
    [before] = await database(query, log_sql=False)
    await observations.confirm_alias("1", before["name_key"], before["unit_ucum"], "64742-0", confirmed_by="1")
    [after] = await database(query, log_sql=False)
    assert (before["outcome"], after["outcome"], after["code"]) == ("needs-input", "needs-input", None)


async def test_two_spellings_of_one_ige_unit_store_one_code_under_their_one_decision(database):
    """`kUA/L` and `ｋＵＡ／Ｌ` both store `k[IU]/L` and share a decision id;
    the full-width one coded cow milk IgG, so two files' readings of one
    test held two codes and one decision row said why for only one."""
    from mirobody.collect import observations

    for i, unit in enumerate(["kUA/L", "ｋＵＡ／Ｌ"]):
        draft = observations.Draft(name_text="牛奶", value_text="1.2", unit_text=unit,
                                   observed_start=datetime(2026, 3, 1, tzinfo=UTC))
        file = observations.Provenance("lab-report", observations.SOURCE_FILE, f"th_files:synthetic-unit-{i}")
        assert (await observations.ingest("1", [draft], file, user_tz="UTC")).inserted == 1
    rows = await database("SELECT code, decision_id FROM th_coding_current ORDER BY observation_id", log_sql=False)
    assert len(rows) == 2 and rows[0] == rows[1] and rows[0]["code"] == "7258-7"


@pytest.mark.parametrize("printings", [
    (("CMV(AB)", "阴性", ""), ("CMV（ＡＢ）", "阴性", "")),
    (("HCV(抗體)", "阴性", ""), ("HCV(抗 體)", "阴性", "")),
    (("牛奶", "1.2", "KIU/L"), ("牛奶", "1.2", "ＫＩＵ／Ｌ")),
])
async def test_spellings_that_share_a_decision_store_one_answer(database, printings):
    """Each pair folds to one name and unit key, so one decision row: the
    second spelling (full-width, or `抗 體` with a space) answered a DNA or
    RNA load, or cow milk IgG, where the first asked or answered otherwise,
    and which one a person's record held depended on which file came first."""
    from mirobody.collect import observations

    for i, (name, value, unit) in enumerate(printings):
        draft = observations.Draft(name_text=name, value_text=value, unit_text=unit,
                                   observed_start=datetime(2026, 3, 1, tzinfo=UTC))
        file = observations.Provenance("lab-report", observations.SOURCE_FILE, f"th_files:synthetic-fold-{i}")
        assert (await observations.ingest("1", [draft], file, user_tz="UTC")).inserted == 1
    rows = await database("SELECT outcome, code, decision_id FROM v_observation ORDER BY id", log_sql=False)
    decisions = await database("SELECT decision_id FROM th_coding_decision", log_sql=False)
    assert len(rows) == 2 and rows[0] == rows[1] and len(decisions) == 1


async def test_an_axial_length_with_its_abbreviation_is_stored_by_its_side(database):
    """`Axial length (AL)` 23.47 mm was stored as body height, 0.02347 m,
    under OD, OS, OU or no heading."""
    from mirobody.collect import observations

    panels = ["IOLMaster OD", "IOLMaster OS", "IOLMaster OU", ""]
    for i, panel in enumerate(panels):
        draft = observations.Draft(name_text="Axial length (AL)", value_text="23.47", unit_text="mm",
                                   panel_text=panel, observed_start=datetime(2026, 3, 1, tzinfo=UTC))
        file = observations.Provenance("lab-report", observations.SOURCE_FILE, f"th_files:synthetic-axial-{i}")
        assert (await observations.ingest("1", [draft], file, user_tz="UTC")).inserted == 1
    rows = await database("SELECT code, outcome FROM v_observation ORDER BY id", log_sql=False)
    assert [(r["code"], r["outcome"]) for r in rows] == [
        ("64742-0", "coded"), ("66067-0", "coded"), (None, "needs-input"), (None, "needs-input")]


async def test_a_side_printed_beside_an_abbreviation_is_stored_as_that_side(database):
    """`Axial length (AL) OD` and `OD Axial length (AL)` were stored to be
    asked about, where the heading's OD was coded: the name less its side
    was `Axial length (AL`."""
    from mirobody.collect import observations

    names = ["Axial length (AL) OD", "OD Axial length (AL)", "Axial length (AL) OS", "Axial length (AL) OU"]
    for i, name in enumerate(names):
        draft = observations.Draft(name_text=name, value_text="23.47", unit_text="mm",
                                   observed_start=datetime(2026, 3, 1, tzinfo=UTC))
        file = observations.Provenance("lab-report", observations.SOURCE_FILE, f"th_files:synthetic-axial-side-{i}")
        assert (await observations.ingest("1", [draft], file, user_tz="UTC")).inserted == 1
    rows = await database("SELECT code, outcome FROM v_observation ORDER BY id", log_sql=False)
    assert [(r["code"], r["outcome"]) for r in rows] == [
        ("64742-0", "coded"), ("64742-0", "coded"), ("66067-0", "coded"), (None, "needs-input")]


async def test_a_migration_numbers_a_files_repeats_alike_in_any_batching(database, monkeypatch):
    """`K1` and `k1` of one file at one time fold to one name: one call wrote
    the second as `repeat:2` and verification looked for it unnumbered, so a
    finished migration reported it missing; written one row per batch, the
    second met the first's identity and was counted `differs`."""
    from mirobody.collect import observations

    monkeypatch.setattr(observations, "user_tz", AsyncMock(return_value="UTC"))
    at = datetime(2026, 3, 1, 8, tzinfo=UTC)

    def legacy(file, name, value):
        return {"user_id": "1", "source_table": "th_files", "source_table_id": file, "indicator": name,
                "start_time": at, "value": value, "unit": "D"}

    together = [legacy("synthetic-one-call", "K1", "41.37"), legacy("synthetic-one-call", "k1", "41.39")]
    assert (await observations.ingest_legacy(together, on_conflict=observations.ON_CONFLICT_VERIFY)).inserted == 2
    assert await observations.legacy_present(together) == [True, True]

    apart = [legacy("synthetic-batched", "K1", "41.37"), legacy("synthetic-batched", "k1", "41.39")]
    for row in apart:
        report = await observations.ingest_legacy([row], on_conflict=observations.ON_CONFLICT_VERIFY)
        assert (report.inserted, report.differs) == (1, 0)
    assert await observations.legacy_present(apart) == [True, True]
    again = await observations.ingest_legacy(apart[::-1], on_conflict=observations.ON_CONFLICT_VERIFY)
    assert (again.inserted, again.skipped, again.differs) == (0, 2, 0)


async def test_a_migration_reads_a_files_stored_numbers_once_a_batch(database, monkeypatch):
    """100 names of one file: the write asked the database for stored repeat
    numbers once a row, and verification once a row again."""
    from mirobody.collect import observations
    from mirobody.kernel.infra import db

    monkeypatch.setattr(observations, "user_tz", AsyncMock(return_value="UTC"))
    execute, asked = db.Transaction.execute, []

    async def counted(self, query, params=None):
        asked.append(query == observations._SELECT_REPEATS)
        return await execute(self, query, params)

    monkeypatch.setattr(db.Transaction, "execute", counted)
    at = datetime(2026, 1, 1, tzinfo=UTC)
    rows = [{"user_id": "1", "source_table": "th_files", "source_table_id": "synthetic-many", "indicator": f"Synthetic {i}",
             "start_time": at, "end_time": at, "value": "10"} for i in range(100)]
    assert (await observations.ingest_legacy(rows, on_conflict=observations.ON_CONFLICT_VERIFY)).inserted == 100
    assert sum(asked) == 1
    asked.clear()
    assert all(await observations.legacy_present(rows))
    assert sum(asked) == 1


@pytest.mark.parametrize("repair", [False, True])
async def test_a_migration_rerun_that_reads_a_unit_again_amends_the_row_not_a_second_reading(database, monkeypatch, repair):
    """An early run could not decrypt a file row's comment and wrote it with
    no unit. A later run that reads `mg/dL` from it numbered the row by
    value, unit and side, found no stored `(90, mg/dL)`, and wrote it as
    `repeat:2`: two visible glucose readings and the retired table dropped.
    It is the same row of `th_series_data` (one name, one time), so it is
    `differs` and stays, or under `repair` amends the one written before."""
    from mirobody.collect import migrate_observations, observations

    monkeypatch.setattr(observations, "user_tz", AsyncMock(return_value="UTC"))
    at = datetime(2026, 3, 1, tzinfo=UTC)
    first = {"user_id": "1", "source_table": "th_files", "source_table_id": "synthetic-legacy", "indicator": "Glucose",
             "start_time": at, "end_time": at, "value": "90", "comment": migrate_observations.MIGRATED_NOTE}
    assert (await observations.ingest_legacy([first], on_conflict=observations.ON_CONFLICT_VERIFY)).inserted == 1
    await database(f"""CREATE TABLE {migrate_observations.RETIRED} (
        id int PRIMARY KEY, user_id text, indicator text, value text, start_time timestamp, end_time timestamp,
        source text, source_table text, source_table_id text, task_id text, comment text, fhir_mapping_info jsonb,
        source_class text, deleted int DEFAULT 0, UNIQUE (user_id, indicator, start_time, end_time))""")
    await database(f"""INSERT INTO {migrate_observations.RETIRED}
        (id, user_id, indicator, value, start_time, end_time, source_table, source_table_id, comment)
        VALUES (1, '1', 'Glucose', '90', :t, :t, 'th_files', 'synthetic-legacy', '{{"unit": "mg/dL"}}')""",
                   {"t": at.replace(tzinfo=None)})

    result = await migrate_observations.migrate(repair=repair)
    rows = await database("SELECT source_record_id, amends, unit_text FROM v_observation", log_sql=False)
    assert len(rows) == 1 and rows[0]["source_record_id"] is None
    if repair:
        assert (result["written"], result["differs"], result["dropped"]) == (1, 0, True)
        assert rows[0]["amends"] is not None and rows[0]["unit_text"] == "mg/dL"
    else:
        assert (result["written"], result["differs"], result["dropped"]) == (0, 1, False)
        assert rows[0]["unit_text"] == ""


async def test_an_ecg_pages_abbreviations_are_coded_and_stay_coded_on_recode(database, monkeypatch):
    """#281 item 3, from the page's text to the stored coding: the table
    rules carry the `心电图` heading into `panel_text`, the writer codes `HR`
    and `RV5` under it, and a recode replays the same answer, which it can
    only do if it reads `panel_text` back. The lab table's `K` keeps the
    resolver's code, and nothing printed outside the ECG section is coded by
    the panel."""
    from mirobody.collect import observations
    from mirobody.collect.files.services.indicator_extractor import IndicatorExtractor, ModelRead
    from mirobody.collect.files.services.indicator_store import save_indicators_to_db

    text = ("<table><tr><td colspan=\"4\">心电图</td></tr>"
            "<tr><th>项目</th><th>结果</th><th>单位</th><th>参考范围</th></tr>"
            "<tr><td>HR</td><td>72</td><td>bpm</td><td>60-100</td></tr>"
            "<tr><td>RV5</td><td>1.85</td><td>mV</td><td>&lt;2.5</td></tr></table>"
            "<table><tr><th>项目</th><th>结果</th><th>单位</th><th>参考范围</th></tr>"
            "<tr><td>K</td><td>4.1</td><td>mmol/L</td><td>3.5-5.3</td></tr>"
            "<tr><td>Na</td><td>140</td><td>mmol/L</td><td>137-147</td></tr></table>")
    # The rules read all four rows; what they leave of the page goes to a
    # model, which answers nothing here, so the rows are the rules' alone.
    monkeypatch.setattr(IndicatorExtractor, "_llm_extract", AsyncMock(return_value=ModelRead(None, 1, 1)))
    reading = await IndicatorExtractor.read_indicators(text)
    report = await save_indicators_to_db("1", reading.rows, datetime(2026, 3, 4), "extracted",
                                         "synthetic-ecg.pdf", reading.extractor, text=text)
    assert report.inserted == 4
    rows = await database("SELECT name_text, panel_text, code, rule FROM v_observation o "
                          "JOIN th_coding_decision d USING (decision_id)", log_sql=False)
    by_name = {r["name_text"]: (r["panel_text"], r["code"], r["rule"]) for r in rows}
    assert by_name["HR"] == ("心电图", "8867-4", "panel:ecg")
    assert by_name["RV5"] == ("心电图", "9995-2", "panel:ecg")
    assert by_name["K"][0] == "" and by_name["K"][2] == "engine:lexical"

    replay = await observations.recode("1")
    assert replay.scanned == 4 and replay.changed == 0


#: A synthetic Apple Watch ECG export (issue #334's reported header shape),
#: every value made up: a small header, then a few hundred microvolt samples
#: this module must never turn into a reading.
_ECG_SAMPLES = "\n".join(f"{0.001 * i:.3f}" for i in range(300))
_ECG_CSV = (
    "Name,Test Person\n"
    'Date of Birth,"Jan 1, 1980"\n'
    "Recorded Date,2026-11-15 08:12:30 +0800\n"
    "Classification,Sinus Rhythm\n"
    "Symptoms,\n"
    "Software Version,2\n"
    'Device,"Watch7,1"\n'
    "Sample Rate,512 hertz\n"
    ",\n"
    "Lead,Lead I\n"
    "Unit,µV\n"
    ",\n"
    ",\n"
    f"{_ECG_SAMPLES}\n"
)


async def test_apple_ecg_reading_is_coded_device_sensed_and_distinct_from_a_lab_classification(database):
    """issue #334's Expected section, at the write side: the recording's
    classification is coded (confident LOINC, not left local), filed as a
    device reading rather than a lab finding, and keyed so it never joins a
    series some other document's bare `Classification` word opened."""
    from mirobody.collect import observations
    from mirobody.collect.files.services.apple_ecg_store import save_ecg_reading
    from mirobody.kernel.decoders import apple_ecg
    from mirobody.standardize import names

    reading = apple_ecg.parse(_ECG_CSV)
    assert reading is not None

    report = await save_ecg_reading("1", reading, "web_uploads/synthetic-ecg.csv")
    assert report.inserted == 1

    # A lab report that happens to print the bare word "Classification".
    await observations.ingest("1", [observations.Draft(
        name_text="Classification", value_text="WHO grade 2",
        observed_start=datetime(2026, 9, 1, tzinfo=UTC),
    )], observations.Provenance(observations.MODALITY_LAB, observations.SOURCE_FILE, "th_files:synthetic-path.pdf"),
        user_tz="UTC")

    rows = await database(
        "SELECT name_text, code, series_id, modality, source_kind, value_text, observed_start, tz, tz_source "
        "FROM v_observation ORDER BY observed_start", log_sql=False)
    assert len(rows) == 2
    ecg_row = next(r for r in rows if r["value_text"] == "Sinus Rhythm")
    lab_row = next(r for r in rows if r["value_text"] == "WHO grade 2")

    assert ecg_row["code"] == "8601-7"
    assert ecg_row["modality"] == observations.MODALITY_DEVICE
    assert ecg_row["source_kind"] == observations.SOURCE_DEVICE
    assert ecg_row["series_id"] != lab_row["series_id"]

    # The recorded instant and its own offset, not the (UTC) test default.
    assert ecg_row["observed_start"].isoformat() == "2026-11-15T00:12:30+00:00"
    assert ecg_row["tz"] == "UTC+08:00"
    assert ecg_row["tz_source"] == "offset-only"

    assert names.chinese_names("8601-7").display == "心电图印象"


async def test_apple_ecg_csv_upload_never_reaches_the_llm_extractor(database, monkeypatch):
    """Through the upload reader end to end: one reading, no model call, the
    row's own recorded time, and the file never handed whole to the text
    model's extraction call (issue #334's negative case)."""
    from mirobody.collect.files.handlers.apple_ecg import AppleEcgHandler
    from mirobody.collect.files.handlers.base import BaseFileHandler, FileProcessingContext
    from mirobody.collect.files.handlers.factory import FileHandlerFactory
    from mirobody.collect.files.memory_upload_file import MemoryUploadFile
    from mirobody.collect.files.services.indicator_extractor import IndicatorExtractor, ModelRead

    llm_extract = AsyncMock(return_value=ModelRead(None, 1, 1))
    monkeypatch.setattr(IndicatorExtractor, "_llm_extract", llm_extract)
    monkeypatch.setattr(BaseFileHandler, "_save_original_text_to_db", AsyncMock())
    monkeypatch.setattr(BaseFileHandler, "_update_file_indicators", AsyncMock())

    class _StubUploader:
        async def upload_file_and_get_url(self, file, key, content_type):
            return f"https://example.invalid/{key}"

    upload = MemoryUploadFile(content=_ECG_CSV.encode("utf-8"), filename="ecg_2026-11-15.csv", content_type="text/csv")
    factory = FileHandlerFactory(uploader=_StubUploader(), temp_manager=None, indicator_extractor=None,
                                 abstract_extractor=None)
    handler = await factory.get_handler(upload)
    assert isinstance(handler, AppleEcgHandler)

    ctx = FileProcessingContext(file=upload, user_id="1", message_id=None, original_filename="ecg_2026-11-15.csv")
    result = await handler.process(ctx)

    assert result["success"] is True, result
    assert result["indicators_count"] == 1
    assert result["extracting"] is False
    llm_extract.assert_not_called()
    assert "Test Person" not in result["original_text"]
    assert "Jan 1, 1980" not in result["original_text"]

    [row] = await database("SELECT value_text, code FROM v_observation", log_sql=False)
    assert row["value_text"] == "Sinus Rhythm"
    assert row["code"] == "8601-7"


@pytest.mark.parametrize("source_order", [("Apple Watch", "iPhone"), ("iPhone", "Apple Watch")])
@pytest.mark.parametrize("same_instant", [False, True], ids=["overlapping", "same-instant"])
async def test_apple_import_selects_one_device_before_cumulative_aggregation(database, monkeypatch, tmp_path, source_order, same_instant):
    from mirobody import cli
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel.infra.config import Config

    records = []
    for second, source in enumerate(source_order):
        second = 0 if same_instant else second
        number = 100 if source == "Apple Watch" else 80
        records.append(f'<Record type="HKQuantityTypeIdentifierStepCount" sourceName="{source}" unit="count" '
                       f'startDate="2026-01-01 10:00:0{second} +0000" endDate="2026-01-01 10:10:0{second} +0000" value="{number}"/>')
    export = tmp_path / "synthetic-export.xml"
    export.write_text("<HealthData>" + "".join(records) + "</HealthData>", encoding="utf-8")
    monkeypatch.setattr(Config, "init", AsyncMock())
    args = argparse.Namespace(file=str(export), into="1", config=[], tz="UTC")
    first = await cli._store_export(args)
    assert first["records"] == first["facts"] == 2
    assert first["added"] > 0
    from mirobody.standardize.aggregate.aggregators.sql_aggregator import SQLAggregator
    sums = await SQLAggregator()._execute_single_sql_aggregation(["1"], ["steps"], datetime(2026, 1, 1), "UTC", {"sum"})
    assert float(sums[0]["sum_value"]) == 100
    if same_instant:
        points = await database("SELECT source_id FROM series_data", log_sql=False)
        assert points == [{"source_id": "Apple Watch"}]
    second = await cli._store_export(args)
    assert second["added"] == 0
    records = await PostgresHealthQuery().catalog("1", None)
    assert any(float(r["latest_value"]) == 100 for r in records if "step" in r["indicator"].lower())


# Three local days of HRV (SDNN) in Shanghai's offset. Read in UTC, the import's
# default, each morning before 08:00 fell on the day before.
_SHANGHAI_HRV = [("2026-11-01 07:10:00", 40), ("2026-11-01 12:00:00", 52), ("2026-11-01 22:30:00", 61),
                 ("2026-11-02 06:00:00", 35), ("2026-11-02 07:30:00", 48), ("2026-11-03 07:10:00", 70)]
_SHANGHAI_DAYS = {"2026-11-01": (51, 40, 61), "2026-11-02": (41.5, 35, 48), "2026-11-03": (70, 70, 70)}


def _hrv_export(tmp_path):
    records = "".join(
        f'<Record type="HKQuantityTypeIdentifierHeartRateVariabilitySDNN" sourceName="Apple Watch" unit="ms" '
        f'startDate="{at} +0800" endDate="{at} +0800" value="{value}"/>' for at, value in _SHANGHAI_HRV)
    export = tmp_path / "synthetic-export.xml"
    export.write_text(f"<HealthData>{records}</HealthData>", encoding="utf-8")
    return export


async def _hrv_days(database, source="apple_health_export"):
    """`{local date: (avg, min, max)}` of the visible daily HRV rows of `source`,
    and every visible row, so a day held twice shows."""
    rows = await database(
        "SELECT name_text, local_date, value_num, tz FROM v_observation WHERE source_ref = :ref "
        "AND name_text LIKE 'daily%HrvSDNN%' ORDER BY local_date, name_text", {"ref": f"aggregate:{source}"},
        log_sql=False)
    days: dict[str, dict[str, float]] = {}
    for r in rows:
        stat = next(s for s in ("Avg", "Min", "Max") if s in r["name_text"])
        days.setdefault(r["local_date"].isoformat(), {})[stat] = float(r["value_num"])
    return {d: (v["Avg"], v["Min"], v["Max"]) for d, v in days.items()}, rows


def _import_args(export, *extra):
    """The arguments `mirobody import apple <export> --into 1` parses to,
    with the parser's own defaults."""
    from mirobody import cli

    parsed = []
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(cli, "_cmd_import", parsed.append)
        cli.main(["import", "apple", str(export), "--into", "1", *extra])
    return parsed[0]


async def _import_as_before(export):
    """What `mirobody import apple --into` did before a record's offset decided
    its day: every reading in `--tz`, here its `UTC` default, and the export's
    UTC dates recalculated."""
    from mirobody.collect import StandardPulseData, StandardPulseMetaInfo, records_from_facts
    from mirobody.collect.ingest import StandardHealthService
    from mirobody.kernel import decoders
    from mirobody.kernel.decoders import apple_export
    from mirobody.standardize import AggregateIndicatorService

    records, span = [], []
    for kind, item in apple_export.iter_items(export):
        found = decoders.decode("apple", kind, item, "UTC")
        span.extend(f.effective_start_ms for f in found)
        records.extend(records_from_facts(found, slug="apple_health", tz="UTC", source_id=item["sourceName"],
                                          source="apple_health_export"))
    data = StandardPulseData(metaInfo=StandardPulseMetaInfo(userId="1", source="apple_health_export", timezone="UTC"),
                             healthData=records)
    assert await StandardHealthService().process_standard_data(data, "1")
    first, last = (datetime.fromtimestamp(ms / 1000, UTC).replace(tzinfo=None) for ms in (min(span), max(span)))
    assert (await AggregateIndicatorService().recalculate_date_range(first, last, user_id="1"))["status"] == "success"


async def test_apple_import_reads_each_day_in_the_records_own_offset(database, monkeypatch, tmp_path):
    from mirobody import cli
    from mirobody.kernel.infra.config import Config

    monkeypatch.setattr(Config, "init", AsyncMock())
    # The person has no zone of their own (the fixture's is UTC) and passes none.
    await cli._store_export(_import_args(_hrv_export(tmp_path)))
    days, rows = await _hrv_days(database)
    assert days == _SHANGHAI_DAYS
    assert {r["tz"] for r in rows} == {"UTC+08:00"}


async def test_apple_reimport_moves_readings_and_retracts_the_days_they_left(database, monkeypatch, tmp_path):
    from mirobody import cli
    from mirobody.kernel.infra.config import Config

    export = _hrv_export(tmp_path)
    await _import_as_before(export)
    days, _rows = await _hrv_days(database)
    assert sorted(days) == ["2026-10-31", "2026-11-01", "2026-11-02"]

    monkeypatch.setattr(Config, "init", AsyncMock())
    result = await cli._store_export(_import_args(export))
    points = await database("SELECT timezone, count(*) AS n FROM series_data GROUP BY timezone", log_sql=False)
    assert points == [{"timezone": "UTC+08:00", "n": len(_SHANGHAI_HRV)}]
    # One figure per statistic per day, on the readings' own days: the UTC days'
    # figures, 31 October's included, are retracted rather than left beside them.
    days, rows = await _hrv_days(database)
    assert days == _SHANGHAI_DAYS
    assert len(rows) == 3 * len(_SHANGHAI_DAYS)
    assert result["moved"] == 3
    retracted = await database("SELECT count(*) AS n FROM th_observation WHERE status = 'entered-in-error' "
                               "AND note_text = 'recalculated:apple_health_export'", log_sql=False)
    assert retracted[0]["n"] == 9
    # Importing again changes nothing.
    before = await database("SELECT count(*) AS n FROM th_observation", log_sql=False)
    await cli._store_export(_import_args(export))
    assert await database("SELECT count(*) AS n FROM th_observation", log_sql=False) == before


@pytest.mark.parametrize("method", ["_aggregate_person_day", "_execute_single_sql_aggregation"])
@pytest.mark.parametrize("failed_call", [1, 2], ids=["first-day", "after-partial-results"])
async def test_apple_reimport_preserves_daily_figures_when_calculation_fails(
    database, monkeypatch, tmp_path, caplog, method, failed_call,
):
    import psycopg
    from mirobody import cli
    from mirobody.standardize.aggregate.aggregators.sql_aggregator import SQLAggregator
    from mirobody.kernel.infra.config import Config

    export = _hrv_export(tmp_path)
    await _import_as_before(export)
    select = "SELECT id, value_text, tz FROM v_observation WHERE source_ref = 'aggregate:apple_health_export' ORDER BY id"
    before = await database(select, log_sql=False)
    assert len(before) == 9
    original = getattr(SQLAggregator, method)
    calls = 0
    message = "synthetic driver message containing bound health data"

    async def fail_one_day(self, *args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == failed_call:
            raise psycopg.OperationalError(message)
        return await original(self, *args, **kwargs)

    monkeypatch.setattr(Config, "init", AsyncMock())
    with monkeypatch.context() as patch:
        patch.setattr(SQLAggregator, method, fail_one_day)
        with pytest.raises(SystemExit, match="Failed to calculate summary data") as error:
            await cli._store_export(_import_args(export))
    assert calls == failed_call
    assert message not in str(error.value) and message not in caplog.text
    assert await database(select, log_sql=False) == before
    # The raw points were stored before recalculation failed; retrying must
    # finish the zone repair rather than leave either day's summaries missing.
    result = await cli._store_export(_import_args(export))
    days, rows = await _hrv_days(database)
    assert days == _SHANGHAI_DAYS and len(rows) == 9
    assert result["moved"] == 3


@pytest.mark.parametrize("days_count", [29, 35, 65])
async def test_apple_import_and_reimport_cover_every_day_across_chunks(database, monkeypatch, tmp_path, days_count):
    from datetime import timedelta
    from mirobody import cli
    from mirobody.kernel.infra.config import Config

    first = datetime(2026, 1, 1)
    records = []
    for day in range(days_count):
        # Keeping the first sample's noon clock across 30-day chunks skipped
        # each next chunk's 01:00 sample, even with the sweep's padded range.
        at = (first + timedelta(days=day, hours=12 if day == 0 else 1)).strftime("%Y-%m-%d %H:%M:%S")
        records.append('<Record type="HKQuantityTypeIdentifierHeartRateVariabilitySDNN" sourceName="Apple Watch" '
                       f'unit="ms" startDate="{at} +0000" endDate="{at} +0000" value="50"/>')
    export = tmp_path / "synthetic-export.xml"
    export.write_text("<HealthData>" + "".join(records) + "</HealthData>", encoding="utf-8")
    monkeypatch.setattr(Config, "init", AsyncMock())
    await cli._store_export(_import_args(export))
    days, rows = await _hrv_days(database)
    assert days == {(first + timedelta(days=day)).date().isoformat(): (50, 50, 50) for day in range(days_count)}
    assert len(rows) == 3 * days_count
    before = await database("SELECT count(*) AS n FROM th_observation", log_sql=False)
    result = await cli._store_export(_import_args(export))
    assert result["added"] == result["moved"] == 0
    assert await _hrv_days(database) == (days, rows)
    assert await database("SELECT count(*) AS n FROM th_observation", log_sql=False) == before


async def test_a_phone_zone_and_an_export_offset_for_one_day_write_it_once(database, monkeypatch, tmp_path):
    """A phone pushes `Asia/Shanghai`, the export reads `UTC+08:00`: one day.
    Computed once per spelling, each pass wrote each day's figure under the
    other zone, an amendment every time."""
    from mirobody import cli
    from mirobody.collect.ingest.repositories.health_data import HealthDataRepository
    from mirobody.standardize import AggregateIndicatorService
    from mirobody.kernel.infra.config import Config

    pushed = [{"user_id": "1", "indicator": "hrvSDNN", "source": "apple_health", "source_id": "Apple Watch",
               "start_time": datetime.strptime(at + " +0800", "%Y-%m-%d %H:%M:%S %z").astimezone(UTC).replace(tzinfo=None),
               "value": str(value), "timezone": "Asia/Shanghai"} for at, value in _SHANGHAI_HRV]
    assert await HealthDataRepository().save_health_records(pushed)
    monkeypatch.setattr(Config, "init", AsyncMock())
    await cli._store_export(_import_args(_hrv_export(tmp_path)))
    for source in ("apple_health", "apple_health_export"):
        days, rows = await _hrv_days(database, source)
        assert days == _SHANGHAI_DAYS
        assert len(rows) == 3 * len(_SHANGHAI_DAYS)
        assert {r["tz"] for r in rows} == {"Asia/Shanghai"}
    before = await database("SELECT count(*) AS n FROM th_observation", log_sql=False)
    await AggregateIndicatorService().recalculate_date_range(datetime(2026, 10, 31), datetime(2026, 11, 3), user_id="1")
    assert await database("SELECT count(*) AS n FROM th_observation", log_sql=False) == before


async def test_vcf_loc_and_rsid_citations_resolve_with_ownership_and_upload_lifecycle(database, tmp_path):
    from mirobody.agent.tool_loader import _envelope_wrapper
    from mirobody.agent.tools.genetic_service import GeneticService
    from mirobody.collect import citations
    from mirobody.collect.files.services import genotype_format
    from mirobody.collect.files.services.genetic_processor import GeneticDataLoader
    from mirobody.standardize.genotype import normalize

    vcf = '##fileformat=VCFv4.2\n#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tSYNTHETIC\n1\t123456\t.\tA\tG\t.\tPASS\t.\tGT\t0/1\n'
    file = tmp_path / "synthetic.vcf"
    file.write_text(vcf, encoding="utf-8")
    record = next(GeneticDataLoader().parse_genetic_file(str(file), genotype_format.sniff(vcf)))
    call = normalize(rsid=record["rsid"], chrom=record["chromosome"], position=record["position"],
                     genotype=record["genotype"], strand=record["strand"], vcf_gt=record["gt"],
                     vcf_ref=record["ref"], vcf_alt=record["alt"])
    assert call.rsid.startswith("loc:")
    await database("INSERT INTO th_files(user_id,file_name,file_key,created_source) VALUES ('1','synthetic.vcf','synthetic.vcf','test')", log_sql=False)
    sets = await database("""INSERT INTO th_genotype_set(user_id,file_key,format_id,vendor,status,n_rows,n_called,
        normalizer_version,site_table_version,activated_at) VALUES ('1','synthetic.vcf','vcf','synthetic','active',2,2,'test','test',now()) RETURNING id""", log_sql=False)
    set_id = sets[0]["id"]
    for identity, position in ((call.rsid, 123456), ("rs1000000001", 123457)):
        await database("""INSERT INTO th_genotype(set_id,rsid,rsid_raw,chrom,position_raw,ref,alt,genotype_raw,gt,
            call_status,zygosity,strand_check) VALUES (:set,:id,'.',:chrom,:pos,:ref,:alt,:raw,:gt,:status,:zygosity,:strand)""",
            {"set":set_id,"id":identity,"chrom":call.chrom,"pos":position,"ref":call.ref,"alt":call.alt,
             "raw":record["genotype_raw"],"gt":call.gt,"status":call.call_status,"zygosity":call.zygosity,"strand":call.strand_check}, log_sql=False)
    service = GeneticService()
    rendered, envelope = await _envelope_wrapper(service.query_genetic_data, {"user_id":"1","session_id":"synthetic-thread"})(
        chromosome="1", start=123456, end=123457, build="raw")
    rids = [row["rid"] for row in envelope.data]
    assert len(rids) == 2 and all(rid in rendered for rid in rids)
    resolved = await citations.resolve_rids("synthetic-thread", "1", rids)
    assert all(r["status"] == "ok" and r["kind"] == "genotype" and r["file"] == "synthetic.vcf" for r in resolved)
    assert all(r["status"] == "unknown" for r in await citations.resolve_rids("synthetic-thread", "2", rids))
    await database("UPDATE th_genotype_set SET status='superseded' WHERE id=:id", {"id":set_id}, log_sql=False)
    assert all(r["status"] == "gone" for r in await citations.resolve_rids("synthetic-thread", "1", rids))


def _apple_medications() -> list[dict]:
    import json

    from mirobody.collect.providers.apple import provider as apple

    sample = (Path(apple.__file__).parent / "samples" / "clinical_medications.json").read_text(encoding="utf-8")
    return json.loads(sample)["medications"]


async def _imported_plans(subject: str = "1") -> dict:
    from mirobody.collect import PostgresMedicationStore

    return {p.concept.text: p for p in await PostgresMedicationStore().list(subject)}


async def test_a_reimport_keeps_what_the_person_did_to_an_imported_plan(database):
    """`put` rewrote every column of an imported plan on each import of the
    same document: a plan the person had stopped read active again, a
    corrected dose and end went back to the record's, and a removed plan came
    back. A re-import now leaves a plan the person has changed as they left
    it, and still rewrites one nobody has touched."""
    from datetime import date

    from mirobody.collect import PostgresMedicationStore
    from mirobody.collect.providers.apple import provider as apple

    routes = importlib.import_module("mirobody.server.routers.medication_router")
    cda, store = apple.CDAProvider(platform=None), PostgresMedicationStore()
    medications = _apple_medications()
    assert await cda._format_medications(medications, "1") == 3
    imported = await _imported_plans()
    metformin, atorvastatin, amoxicillin = (
        imported[name].plan_id for name in ("Metformin 500 mg", "Atorvastatin", "Amoxicillin 500 mg"))

    stopped = await routes.stop_medication(metformin, user_id="1")
    assert (stopped.code, stopped.data.get("status")) == (0, "stopped"), stopped.msg
    # A correction that does not also confirm the plan: what an API client
    # may send. The web client's save confirms; either way it is the person's.
    corrected = await routes.update_medication(atorvastatin, routes.MedicationPatch(
        schedule=[{"dose": {"value": 40, "unit": "mg"}, "doses_per_day": 1}], end_date=date(2027, 6, 30)), user_id="1")
    assert corrected.code == 0, corrected.msg
    changed = await _imported_plans()
    assert changed["Atorvastatin"].confirmed is False

    assert await cda._format_medications(medications, "1") == 3
    again = await _imported_plans()
    assert again == changed
    assert [(c.start, c.closed_by) for c in await store.courses(metformin)] == [(date(2026, 1, 5), "stopped")]
    assert (again["Atorvastatin"].schedule[0].dose.value, again["Atorvastatin"].end) == (40.0, date(2027, 6, 30))

    # The clinic revises its record: the untouched plan follows it, the two
    # the person changed stay theirs.
    revised = [dict(m) for m in medications]
    for entry in revised:
        if entry.get("id") == "ms-synthetic-2":
            entry["effectivePeriod"] = {"start": "2025-09-01", "end": "2025-09-10"}
        elif entry.get("id") == "ms-synthetic-1":
            entry["dosage"] = [{"text": "1000 mg twice daily"}]
        elif entry.get("id") == "cda-flat-1":
            entry["dose"] = 10
    assert await cda._format_medications(revised, "1") == 3
    followed = await _imported_plans()
    assert followed["Amoxicillin 500 mg"].end == date(2025, 9, 10)
    assert {k: v for k, v in followed.items() if k != "Amoxicillin 500 mg"} == {
        k: v for k, v in changed.items() if k != "Amoxicillin 500 mg"}

    removed = await routes.delete_medication(amoxicillin, user_id="1")
    assert removed.code == 0, removed.msg
    assert await cda._format_medications(revised, "1") == 3
    assert set(await _imported_plans()) == {"Metformin 500 mg", "Atorvastatin"}
    assert (await store.get(amoxicillin)).status == "entered_in_error"


async def test_a_plan_stopped_or_removed_before_the_marker_existed_is_kept_on_reimport(database):
    """A stop or a removal made before `person_changed_at` existed left a
    closed course or `entered_in_error`; the schema's backfill reads those, so
    the next re-import does not undo them either."""
    from datetime import date

    from mirobody.collect import PostgresMedicationStore
    from mirobody.collect.providers.apple import provider as apple

    schema = (Path(__file__).resolve().parents[1] / "schema" / "31_medications.sql").read_text(encoding="utf-8")
    backfill = schema[schema.index("UPDATE th_medication_plan p SET person_changed_at"):]
    backfill = backfill[:backfill.index(";")]
    cda, store = apple.CDAProvider(platform=None), PostgresMedicationStore()
    medications = _apple_medications()
    await cda._format_medications(medications, "1")
    plans = await _imported_plans()
    metformin, amoxicillin = plans["Metformin 500 mg"].plan_id, plans["Amoxicillin 500 mg"].plan_id
    await store.transition("1", metformin, "stop", today=date(2026, 6, 1))
    await store.transition("1", amoxicillin, "void", today=date(2026, 6, 1))
    await database("UPDATE th_medication_plan SET person_changed_at = NULL", log_sql=False)
    await database(backfill, log_sql=False)
    marked = await database("SELECT plan_id FROM th_medication_plan WHERE person_changed_at IS NOT NULL", log_sql=False)
    assert {r["plan_id"] for r in marked} == {metformin, amoxicillin}

    await cda._format_medications(medications, "1")
    assert ((await store.get(metformin)).status, (await store.get(amoxicillin)).status) == ("stopped", "entered_in_error")


async def test_medication_citations_resolve_live(database):
    """A plan, a dose and a course each resolve to the row they were shown
    as, and a deleted plan to "gone"."""
    from mirobody.agent.tool_loader import _envelope_wrapper
    from mirobody.agent.tools.medications_service import MedicationsService
    from mirobody.collect import citations

    await database("""INSERT INTO th_medication_plan(plan_id,user_id,concept_key,concept_text,schedule,start_date)
        VALUES ('synthetic-plan','1','text:synthetic',encrypt_content('Synthetic metformin'),'[]','2026-01-01')""",
        log_sql=False)
    await database("""INSERT INTO th_medication_course(course_id,plan_id,user_id,start_date)
        VALUES ('synthetic-course','synthetic-plan','1','2026-01-01')""", log_sql=False)
    await database("""INSERT INTO th_dose_event(event_id,plan_id,user_id,status,taken_at_ms,tz,local_date)
        VALUES ('synthetic-event','synthetic-plan','1','taken',1780300800000,'UTC','2026-06-01')""", log_sql=False)
    service, rids = MedicationsService(tz=lambda _: "UTC"), {}
    for view, args in (("plan", {}), ("history", {}), ("log", {"start": "2026-06-01", "end": "2026-06-01"})):
        rendered, envelope = await _envelope_wrapper(service.query_medications,
                                                     {"user_id": "1", "session_id": "synthetic-med-thread"})(view=view, **args)
        [row] = envelope.data
        assert row["rid"] in rendered and "event_id" not in row
        rids[view] = row["rid"]
    resolved = {r["view"]: r for r in await citations.resolve_rids("synthetic-med-thread", "1", list(rids.values()))}
    assert {view: (r["status"], r["kind"], r["medication"]) for view, r in resolved.items()} == dict.fromkeys(rids, ("ok", "medication", "Synthetic metformin"))
    assert all(r["status"] == "unknown" for r in await citations.resolve_rids("synthetic-med-thread", "2", list(rids.values())))
    await database("UPDATE th_medication_plan SET deleted = 1 WHERE plan_id = 'synthetic-plan'", log_sql=False)
    after = {r["rid"]: r["status"] for r in await citations.resolve_rids("synthetic-med-thread", "1", list(rids.values()))}
    assert after[rids["plan"]] == after[rids["history"]] == "gone"


async def test_a_plan_entered_ended_reads_completed_wherever_its_course_is_read(database):
    """`create` opens the course of a plan entered with an end date, as it
    should (the date can still move). Read raw, that course stayed open for
    good; the history view, the courses route and a cited course each read it
    as completed on the plan's end, with the dose."""
    from datetime import date

    from mirobody.agent.tool_loader import _envelope_wrapper
    from mirobody.agent.tools.medications_service import MedicationsService
    from mirobody.collect import PostgresMedicationStore, citations
    from mirobody.kernel import meds

    # The package exports the APIRouter under the module's name.
    routes = importlib.import_module("mirobody.server.routers.medication_router")
    plan = meds.MedicationPlan(
        plan_id="synthetic-ended", concept=meds.MedicationConcept(text="Synthetic levothyroxine"),
        schedule=(meds.DoseInstruction(dose=meds.Dose(25, "ug"), doses_per_day=1),),
        start=date(2024, 7, 25), end=date(2024, 9, 7), subject_id="1", source="web")
    assert await PostgresMedicationStore().create(plan)
    rendered, envelope = await _envelope_wrapper(MedicationsService(tz=lambda _: "UTC").query_medications,
                                                 {"user_id": "1", "session_id": "synthetic-ended-thread"})(view="history")
    [row] = envelope.data
    assert (row["schedule"], row["end"], row["closed_by"]) == ("25 ug 1x/day", "2024-09-07", "completed")
    [cited] = await citations.resolve_rids("synthetic-ended-thread", "1", [row["rid"]])
    assert (cited["status"], cited["end"], cited["closed_by"]) == ("ok", "2024-09-07", "completed")
    response = await routes.medication_courses("synthetic-ended", user_id="1")
    assert response.data["items"] == [{"plan_id": "synthetic-ended", "start_date": "2024-07-25",
                                       "end_date": "2024-09-07", "closed_by": "completed"}]
    stored = await PostgresMedicationStore().courses("synthetic-ended")
    assert [(c.end, c.closed_by) for c in stored] == [(None, None)]


async def test_an_apple_imported_plan_has_its_course_wherever_courses_are_read(database):
    """The Apple import writes each plan with `put`, which stores no course,
    and the history view and `/courses` listed stored courses only: every
    imported medication was missing from both. Each reads as the course its
    dates imply, with the dose; a re-import writes no course and no second
    plan, and a stop stores the one course the history already showed."""
    import json
    from datetime import date

    from mirobody.agent.tool_loader import _envelope_wrapper
    from mirobody.agent.tools.medications_service import MedicationsService
    from mirobody.collect import PostgresMedicationStore, citations
    from mirobody.collect.providers.apple import provider as apple

    routes = importlib.import_module("mirobody.server.routers.medication_router")
    sample = json.loads((Path(apple.__file__).parent / "samples" / "clinical_medications.json").read_text("utf-8"))
    cda = apple.CDAProvider(platform=None)

    async def history(thread):
        _, envelope = await _envelope_wrapper(MedicationsService(tz=lambda _: "UTC").query_medications,
                                              {"user_id": "1", "session_id": thread})(view="history")
        return envelope.data

    async def counts():
        rows = await database("SELECT (SELECT COUNT(*) FROM th_medication_plan) AS plans,"
                              " (SELECT COUNT(*) FROM th_medication_course) AS courses", log_sql=False)
        return rows[0]["plans"], rows[0]["courses"]

    assert await cda._format_medications(sample["medications"], "1") == 3
    expected = [
        ("Metformin 500 mg", "500 mg 2x/day", "2026-01-05", "", "open"),
        ("Atorvastatin", "20 mg 1x/day", "2025-11-02", "", "open"),
        ("Amoxicillin 500 mg", "1 {capsule} 3x/day", "2025-09-01", "2025-09-08", "completed"),
    ]
    rows = await history("synthetic-apple-thread")
    assert [(r["medication"], r["schedule"], r["start"], r["end"], r["closed_by"]) for r in rows] == expected
    cited = await citations.resolve_rids("synthetic-apple-thread", "1", [r["rid"] for r in rows])
    assert [(c["status"], c["start"], c["end"], c["closed_by"] or "open") for c in cited] == [
        ("ok", start, end, closed_by) for _, _, start, end, closed_by in expected]
    ended = rows[2]["plan_id"]
    response = await routes.medication_courses(ended, user_id="1")
    assert response.data["items"] == [{"plan_id": ended, "start_date": "2025-09-01", "end_date": "2025-09-08",
                                       "closed_by": "completed"}]
    assert await counts() == (3, 0)

    assert await cda._format_medications(sample["medications"], "1") == 3
    assert await counts() == (3, 0)
    assert [(r["medication"], r["start"], r["end"]) for r in await history("synthetic-apple-again")] == [
        (medication, start, end) for medication, _, start, end, _ in expected]

    metformin = rows[0]["plan_id"]
    await PostgresMedicationStore().transition("1", metformin, "stop", today=date(2026, 6, 1))
    response = await routes.medication_courses(metformin, user_id="1")
    assert response.data["items"] == [{"plan_id": metformin, "start_date": "2026-01-05", "end_date": "2026-06-01",
                                       "closed_by": "stopped"}]
    assert await counts() == (3, 1)


async def test_health_data_e2e_script_runs_over_synthetic_rows(database, monkeypatch, caplog):
    from mirobody.collect import observations
    from mirobody.server.demo import PHI_CANARY
    from mirobody.kernel.infra.config import Config

    report = await observations.ingest("1", [
        observations.Draft(name_text="RestingHeartRate-RHR", value_text="60", unit_text="/min",
                           note_text=PHI_CANARY, observed_start=datetime(2025, 6, 1, tzinfo=UTC)),
        observations.Draft(name_text="RestingHeartRate-RHR", value_text="62", unit_text="/min",
                           observed_start=datetime(2025, 6, 2, tzinfo=UTC)),
    ], observations.Provenance(modality="lab-report", source_kind="file", source_ref="th_files:synthetic-e2e"), user_tz="UTC")
    assert report.inserted == 2
    script = Path(__file__).resolve().parents[2] / "scripts" / "e2e_health_data.py"
    spec = importlib.util.spec_from_file_location("health_data_e2e_gate", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(Config, "init", AsyncMock())
    assert await module.run("1", None) == 0
    assert PHI_CANARY not in caplog.text


@pytest.mark.parametrize('left,right,expected', _EXPORT_COLLISIONS)
@pytest.mark.parametrize('reverse', [False,True])
@pytest.mark.parametrize('batch_size', [1,10000])
async def test_export_collisions_execute_on_postgres(database,monkeypatch,left,right,expected,reverse,batch_size):
    repository = importlib.import_module('mirobody.collect.ingest.repositories.health_data')
    monkeypatch.setattr(repository,'_BATCH_SIZE',batch_size)
    readings = [left,right][::-1] if reverse else [left,right]
    records = [{'user_id':'1','indicator':'steps','source':'apple_health_export','start_time':datetime(2026,1,1,10),'value':value,'timezone':'UTC','source_id':name,'task_id':task} for name,value,task in readings]
    assert await repository.HealthDataRepository().save_health_records(records)
    rows = await database('SELECT source_id,value,task_id FROM series_data',log_sql=False)
    assert (rows[0]['source_id'],rows[0]['value'],rows[0]['task_id']) == expected

@pytest.mark.parametrize('source', ['apple_health_export','apple_health','vital.synthetic'])
async def test_device_updates_still_apply_on_postgres(database,source):
    repository = importlib.import_module('mirobody.collect.ingest.repositories.health_data')
    record={'user_id':'1','indicator':'steps','source':source,'start_time':datetime(2026,1,1,10),'value':'100','timezone':'UTC','source_id':'Apple Watch'}
    writer=repository.HealthDataRepository()
    assert await writer.save_health_records([record])
    assert await writer.save_health_records([{**record,'value':'120','task_id':'synthetic-repair'}])
    rows=await database('SELECT source_id,value,task_id FROM series_data',log_sql=False)
    assert (rows[0]['source_id'],rows[0]['value'],rows[0]['task_id']) == ('Apple Watch','120','synthetic-repair')

@pytest.mark.parametrize('old_task,new_task', [(None,'filtered_out_of_range'),('filtered_out_of_range',None)])
async def test_same_export_device_can_correct_range_status_postgres(database,old_task,new_task):
    repository = importlib.import_module('mirobody.collect.ingest.repositories.health_data')
    record={'user_id':'1','indicator':'steps','source':'apple_health_export','start_time':datetime(2026,1,1,10),'value':'100','timezone':'UTC','source_id':'Apple Watch','task_id':old_task}
    writer=repository.HealthDataRepository()
    assert await writer.save_health_records([record])
    assert await writer.save_health_records([{**record,'task_id':new_task}])
    rows=await database('SELECT source_id,value,task_id FROM series_data',log_sql=False)
    assert (rows[0]['source_id'],rows[0]['value'],rows[0]['task_id']) == ('Apple Watch','100',new_task)


_EVIDENCE_CASES = {
    "unverified": [("2026-01-01T09:00", "llm-unverified", False)],
    "verified": [("2026-01-01T09:00", "lab-report", False)],
    "unknown": [("2026-01-01T09:00", "", False)],
    "mixed": [("2026-01-01T09:00", "llm-unverified", False), ("2026-01-02T09:00", "lab-report", False)],
    "window": [("2026-01-01T09:00", "llm-unverified", False), ("2026-01-02T09:00", "lab-report", False)],
    "elected-verified": [("2026-01-01T09:00", "lab-report", True), ("2026-01-01T10:00", "llm-unverified", False)],
    "latest-verified": [("2026-01-01T09:00", "llm-unverified", False), ("2026-01-01T10:00", "lab-report", False)],
}


@pytest.mark.parametrize("case", list(_EVIDENCE_CASES))
@pytest.mark.parametrize("view", ["catalog", "stats", "raw", "latest", "minute", "hour", "day", "week", "month"])
async def test_evidence_survives_actual_writes_windows_and_elected_answers(database, case, view):
    from mirobody.agent.tools.health_indicators_service import _envelope_for
    from mirobody.collect import observations
    from mirobody.collect.files.services.indicator_store import save_indicators_to_db
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    for index, (day, modality, elected) in enumerate(_EVIDENCE_CASES[case]):
        at = datetime.fromisoformat(day).replace(tzinfo=UTC)
        value = 33 + index
        if modality:
            text = f"ALT {value + 10 if modality == 'llm-unverified' else value} U/L"
            report = await save_indicators_to_db("1", [{"original_indicator":"ALT", "value":str(value),
                "unit":"U/L", "detection_method":"laboratory"}], at, "extracted", f"synthetic-evidence-{index}", text=text)
        else:
            report = await observations.ingest("1", [observations.Draft(name_text="ALT", value_text=str(value),
                unit_text="U/L", observed_start=at)], observations.Provenance(modality="", source_kind="file",
                source_ref=f"th_files:synthetic-evidence-{index}"), user_tz="UTC")
        assert report.inserted == 1
        stored = await database("SELECT modality, series_id, local_date FROM v_observation WHERE id=:id",
                                {"id": report.ids[0]}, log_sql=False)
        assert stored[0]["modality"] == modality
        if elected:
            await database("INSERT INTO th_day_authority(user_id,series_id,local_date,observation_id,rule,candidates) "
                           "VALUES ('1',:series,:day,:id,'synthetic-election',2)",
                           {"series":stored[0]["series_id"],"day":stored[0]["local_date"],"id":report.ids[0]}, log_sql=False)

    reader = PostgresHealthQuery()
    selection = query.Selection(indicators=("ALT",))
    window = query.resolve_window("UTC", start="2026-01-02", end="2026-01-02", hours=24,
        now=datetime(2026, 10, 14, tzinfo=UTC)) if case == "window" else query.Window(0, 0, "UTC")
    if view == "catalog":
        method, rows = "catalog", await reader.catalog("1", window)
    elif view == "raw":
        method, rows = "readings", await reader.readings("1", selection, window, limit=30)
    elif view in ("stats", "latest"):
        method, rows = view, await getattr(reader, view)("1", selection, window)
    else:
        method, rows = "buckets", await reader.buckets("1", selection, window, resolution=view, limit=30)
    assert rows
    expected = case not in ("verified", "unknown", "window")
    if case == "mixed" and view == "latest":
        expected = False
    if case == "elected-verified" and view in ("stats", "latest", "day", "week", "month"):
        expected = False
    if case == "latest-verified" and view in ("latest", "day", "week", "month"):
        expected = False
    if view not in ("raw", "latest"):
        assert any(r["unverified"] for r in rows) is expected
    request = query.QueryRequest(selection=selection, view="raw" if view == "catalog" else view,
                                 start=window.start if case == "window" else "", end=window.end if case == "window" else "")
    envelope = _envelope_for(method, request, window, rows)
    assert any("check the file" in note for note in envelope.assumptions) is expected


async def test_stats_sum_is_the_total_over_every_reading_of_an_unelected_day(database):
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    drafts = [observations.Draft(name_text="activeDuration", value_text=str(ms), unit_text="ms",
                                 observed_start=datetime(2026, 1, 1, hour, tzinfo=UTC))
              for ms, hour in ((600000, 8), (1200000, 12), (900000, 18))]
    await observations.ingest("1", drafts, observations.Provenance("device-sensed", "device", "synthetic-sum",
                                                                   vendor="synthetic-research"), user_tz="UTC")
    [stats] = await PostgresHealthQuery().stats("1", query.Selection(indicators=("activeDuration",)), query.Window(0, 0, "UTC"))
    # Three logs on one day, none elected. A total over more rows than the raw
    # view returns could only be rebuilt as avg x count before `sum` existed.
    assert (stats["count"], stats["unit"]) == (3, "ms")
    assert stats["sum"] == pytest.approx(2_700_000)
    assert stats["avg"] == pytest.approx(900_000)


async def test_a_keyword_reaches_a_lab_and_a_device_series_under_one_name(database):
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery

    at = datetime(2026, 1, 1, 8, tzinfo=UTC)
    await observations.ingest("1", [observations.Draft(name_text="Glucose", value_text="7.4", unit_text="mmol/L",
                                                       observed_start=at)],
                              observations.Provenance("lab-report", "file", "th_files:synthetic-lab"), user_tz="UTC")
    await observations.ingest("1", [observations.Draft(name_text="Glucose", value_text="6.9", unit_text="mmol/L",
                                                       observed_start=at)],
                              observations.Provenance("device-sensed", "device", "device:synthetic-cgm",
                                                      vendor="synthetic-cgm"), user_tz="UTC")
    series = {r["series_id"] for r in await database("SELECT series_id FROM v_observation", log_sql=False)}
    assert len(series) == 2  # a device reading keeps its own namespace, not the lab's LOINC
    found = await PostgresHealthQuery()._by_keywords("1", ("glucose",), None)
    assert set(found) == series


async def test_a_minute_bucket_window_reaches_an_exact_clock_time_within_a_day(database):
    """`_window_clause`'s day-level filter cannot see an hour named in
    `end`, so `view="minute"` always read the whole day regardless; a
    narrower `end` within the same day must actually cut what SQL returns,
    not just the cap on top of it (#303)."""
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    drafts = [observations.Draft(name_text="Synthetic clock probe", value_text=str(60 + hour), unit_text="count",
                                 observed_start=datetime(2026, 1, 1, hour, tzinfo=UTC)) for hour in range(24)]
    await observations.ingest("1", drafts, observations.Provenance("device-sensed", "device", "synthetic-clock",
                                                                   vendor="synthetic-research"), user_tz="UTC")
    hq = PostgresHealthQuery()
    selection = query.Selection(indicators=("Synthetic clock probe",))

    whole_day = query.resolve_window("UTC", start="2026-01-01", end="2026-01-01", hours=24,
                                     now=datetime(2026, 1, 2, tzinfo=UTC))
    rows = await hq.buckets("1", selection, whole_day, resolution="minute", limit=92)
    assert [r["period"] for r in rows] == [f"2026-01-01 {h:02d}:00" for h in range(24)]

    # A sub-day `end` must narrow the SQL filter itself: everything after
    # 09:00 is gone, not merely ranked behind the cap.
    narrowed_end = query.resolve_window("UTC", start="2026-01-01", end="2026-01-01T09:00", hours=24,
                                        now=datetime(2026, 1, 2, tzinfo=UTC))
    rows = await hq.buckets("1", selection, narrowed_end, resolution="minute", limit=92)
    assert [r["period"] for r in rows] == [f"2026-01-01 {h:02d}:00" for h in range(10)]

    # And a sub-day `start` excludes everything before it the same way.
    narrowed_start = query.resolve_window("UTC", start="2026-01-01T09:00", end="2026-01-01", hours=24,
                                          now=datetime(2026, 1, 2, tzinfo=UTC))
    rows = await hq.buckets("1", selection, narrowed_start, resolution="minute", limit=92)
    assert [r["period"] for r in rows] == [f"2026-01-01 {h:02d}:00" for h in range(9, 24)]


async def test_a_subday_bucket_keeps_each_rows_own_local_day_not_the_accounts_current_one(database):
    """A row's own recorded `tz` can differ from the account's CURRENT zone:
    after travel, or an Apple export imported with the default `--tz UTC`
    for a person whose profile reads Asia/Shanghai. `_window_clause`'s day
    filter already reads every row by ITS OWN `local_date`, written at
    ingestion from the row's own `tz` - so `view=minute`/`view=hour` must
    agree with `view=day` about which calendar day a row is even on.
    Comparing an absolute instant resolved in the ACCOUNT's zone instead
    disagreed with that (review of #303, commit 1)."""
    from datetime import timedelta
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    await database("UPDATE health_app_user SET tz = 'Asia/Shanghai' WHERE id = 1", log_sql=False)
    # No `tz` of its own, so `_placed` falls back to `user_tz="UTC"` below -
    # the row's OWN zone, independent of the account's current one. Spans
    # UTC 2026-03-09 15:00 through 2026-03-10 17:00: part of UTC day 03-09,
    # part of UTC day 03-10.
    drafts = [observations.Draft(name_text="Synthetic travel probe", value_text=str(h), unit_text="count",
                                 observed_start=datetime(2026, 3, 9, 15, tzinfo=UTC) + timedelta(hours=h))
              for h in range(27)]
    await observations.ingest("1", drafts, observations.Provenance("device-sensed", "device", "synthetic-travel",
                                                                   vendor="synthetic-research"), user_tz="UTC")
    stored_days = {r["local_date"].isoformat() for r in
                   await database("SELECT local_date FROM v_observation", log_sql=False)}
    assert stored_days == {"2026-03-09", "2026-03-10"}  # confirms the fixture, not yet the bug

    hq = PostgresHealthQuery()
    selection = query.Selection(indicators=("Synthetic travel probe",))
    tz = await hq.tz("1")
    assert tz == "Asia/Shanghai"  # the account's CURRENT zone, read by every view

    window = query.resolve_window(tz, start="2026-03-10", end="2026-03-10", hours=24,
                                  now=datetime(2026, 3, 12, tzinfo=UTC))
    for resolution in ("minute", "hour"):
        rows = await hq.buckets("1", selection, window, resolution=resolution, limit=92)
        assert rows, f"{resolution}: expected the rows recorded on local_date 2026-03-10"
        assert all(r["period"].startswith("2026-03-10") for r in rows), (
            f"{resolution}: a date-only window must read the rows view=day does, by each "
            f"row's own local_date, not an instant resolved in the account's zone; got "
            f"periods {[r['period'] for r in rows]}")


async def test_raw_readings_reach_the_whole_day_by_following_the_cut_notes_own_end(database):
    """`view=raw`, the schema's DEFAULT, keeps the newest `ROW_CAP` (50)
    readings per indicator; the day before the oldest of them is still the
    SAME day. Following the cut note's own `end=` suggestion, call after
    call, must reach every reading of the day with none repeated and none
    skipped, oldest reading last (#303 follow-up, PR #309)."""
    from datetime import timedelta
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService

    drafts = [observations.Draft(name_text="Synthetic dense readings", value_text=str(i), unit_text="count",
                                 observed_start=datetime(2026, 3, 10, tzinfo=UTC) + timedelta(minutes=12 * i))
              for i in range(120)]
    await observations.ingest("1", drafts, observations.Provenance("device-sensed", "device", "synthetic-dense",
                                                                   vendor="synthetic-research"), user_tz="UTC")
    service = HealthIndicatorsService(PostgresHealthQuery(), outside_note=False)

    seen: list[str] = []
    end = ""
    for _ in range(4):  # 50 + 50 + 20 converges well inside 4 calls
        kwargs = {"indicators": ["Synthetic dense readings"], "view": "raw", "start": "2026-03-10"}
        if end:
            kwargs["end"] = end
        envelope = await service.envelope({"user_id": "1"}, **kwargs)
        times = [r["time"] for r in envelope.data]
        assert times == sorted(times, reverse=True)  # raw is always newest first
        seen.extend(times)
        if not envelope.meta.truncated:
            break
        assert "end=2026-03-09" not in envelope.meta.cut  # the bug: skipping to the day before
        match = re.search(r"end=(\S+)", envelope.meta.cut)
        assert match, envelope.meta.cut
        end = match.group(1).rstrip(".")
    else:
        pytest.fail("did not converge to the whole day in 4 calls")

    assert len(seen) == len(set(seen)) == 120  # every reading, none repeated, none skipped
    assert seen[-1].startswith("2026-03-10 00:00")  # the day's first reading, reached last


async def test_hour_buckets_say_when_the_minimum_and_maximum_happened_ties_earliest(database):
    """"What was my lowest heart rate between 2 and 5am, and when" needs a
    clock time an hour bucket's `min`/`max` alone cannot give. `min_at`/
    `max_at` answer it without falling back to `view=minute`, which
    `BUCKET_CAP` may already have cut (#303)."""
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    # Within hour 10: two readings tie at the minimum (50) and two tie at the
    # maximum (90); the earlier of each pair must win.
    at = [(5, 70), (10, 50), (20, 90), (30, 50), (45, 90)]
    drafts = [observations.Draft(name_text="Synthetic hourly extremes", value_text=str(value), unit_text="count",
                                 observed_start=datetime(2026, 1, 1, 10, minute, tzinfo=UTC)) for minute, value in at]
    await observations.ingest("1", drafts, observations.Provenance("device-sensed", "device", "synthetic-extremes",
                                                                   vendor="synthetic-research"), user_tz="UTC")
    hq = PostgresHealthQuery()
    selection = query.Selection(indicators=("Synthetic hourly extremes",))
    window = query.Window(0, 0, "UTC")

    [hour_row] = await hq.buckets("1", selection, window, resolution="hour", limit=10)
    assert (hour_row["min"], hour_row["min_at"]) == (50, "10:10")
    assert (hour_row["max"], hour_row["max_at"]) == (90, "10:20")

    # `minute` buckets never carry them: a minute bucket already IS the
    # minute its one value fell in.
    minute_rows = await hq.buckets("1", selection, window, resolution="minute", limit=10)
    assert all(r["min_at"] == "" and r["max_at"] == "" for r in minute_rows)

    # The model-facing table shows the columns only where they carry a value.
    from mirobody.agent.tools._render import render_compact
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService

    service = HealthIndicatorsService(hq, outside_note=False)
    hour_text = render_compact(await service.envelope({"user_id": "1"}, indicators=["Synthetic hourly extremes"],
                                                       view="hour"))
    assert "min_at" in hour_text and "10:10" in hour_text and "10:20" in hour_text
    minute_text = render_compact(await service.envelope({"user_id": "1"}, indicators=["Synthetic hourly extremes"],
                                                         view="minute"))
    assert "min_at" not in minute_text


async def test_a_day_figure_names_no_clock_time(database):
    """A day figure (`grain='day'`, as Apple's `dailyMinHeartRates`) is
    stored at local midnight; it is a statistic of the whole day, not a
    reading taken then. Shown at 00:00 (an hour bucket, its `min_at`, a raw
    timestamp), a local model answered "the lowest was 48, at 00:00" (1.6.2
    release test). Every view shows it as its date alone."""
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    day = observations.Draft(name_text="Synthetic daily minimum", value_text="48", unit_text="count",
                             observed_start=datetime(2026, 1, 2, tzinfo=UTC),
                             observed_end=datetime(2026, 1, 3, tzinfo=UTC),
                             grain=observations.GRAIN_DAY, stat="minimum")
    await observations.ingest("1", [day], observations.Provenance("device-sensed", "device", "synthetic-day-figure",
                                                                  vendor="synthetic-research"), user_tz="UTC")
    hq = PostgresHealthQuery()
    selection = query.Selection(indicators=("Synthetic daily minimum",))
    # It has no hour: a sub-day bucket of it is labelled with the date alone
    # (with `00:00` in the label, the local model still answered "at 00:00").
    for resolution in ("hour", "minute"):
        [row] = await hq.buckets("1", selection, query.Window(0, 0, "UTC"), resolution=resolution, limit=10)
        assert (row["period"], row["min"], row["min_at"], row["max_at"]) == ("2026-01-02", 48, "", "")
    # The default `raw` view shows it as its date, with no midnight clock.
    [raw_row] = await hq.readings("1", selection, query.Window(0, 0, "UTC"), limit=10)
    assert raw_row["time"] == "2026-01-02"

    # A window (a sleep session's minimum, stored at the session's start)
    # gives no clock time to an hour bucket either: its extreme happened
    # somewhere inside the window, not at 23:00.
    night = observations.Draft(name_text="Synthetic session minimum", value_text="51", unit_text="count",
                               observed_start=datetime(2026, 1, 3, 23, tzinfo=UTC),
                               observed_end=datetime(2026, 1, 4, 6, tzinfo=UTC))
    await observations.ingest("1", [night], observations.Provenance("device-sensed", "device", "synthetic-window",
                                                                    vendor="synthetic-research"), user_tz="UTC")
    [session] = await hq.buckets("1", query.Selection(indicators=("Synthetic session minimum",)),
                                 query.Window(0, 0, "UTC"), resolution="hour", limit=10)
    assert (session["min"], session["min_at"]) == (51, "")

    # One series holding a day figure (40, at midnight) and a reading taken at
    # 00:15 (90) in the same hour: the minimum is the day figure, which has
    # no time, so `min_at` is empty rather than the other reading's 00:15.
    mixed = observations.Provenance("device-sensed", "device", "synthetic-mixed", vendor="synthetic-research")
    await observations.ingest("1", [
        observations.Draft(name_text="Synthetic mixed bucket", value_text="40", unit_text="count",
                           observed_start=datetime(2026, 1, 5, tzinfo=UTC), observed_end=datetime(2026, 1, 6, tzinfo=UTC),
                           grain=observations.GRAIN_DAY, stat="minimum"),
        observations.Draft(name_text="Synthetic mixed bucket", value_text="90", unit_text="count",
                           observed_start=datetime(2026, 1, 5, 0, 15, tzinfo=UTC)),
    ], mixed, user_tz="UTC")
    [both] = await hq.buckets("1", query.Selection(indicators=("Synthetic mixed bucket",)),
                              query.Window(0, 0, "UTC"), resolution="hour", limit=10)
    assert (both["min"], both["min_at"], both["max"], both["max_at"]) == (40, "", 90, "00:15")


@pytest.mark.parametrize("view", ["raw", "minute", "hour", "day", "week", "month", "stats", "latest", "trend"])
async def test_every_view_names_a_series_as_the_catalogue_does(database, view):
    """A series' name is written out in each statement that reads one, and the
    aggregate ones took it from the LOINC catalogue alone. Only a coded series
    has a catalogue name, and every aggregate test held coded series, so a
    device series and an uncoded `local:` lab line came back nameless from
    stats, trend and every bucket view while the catalogue named them: four
    sleep-stage percentages in `view=stats` were four rows of `%`. Whichever
    statement a view runs, every row names its series as the catalogue does."""
    from mirobody import standardize
    from mirobody.agent.tools._render import render_compact
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    series = {
        "Cholesterol, Total": (observations.Provenance("lab-report", "file", "th_files:synthetic-panel"), "mmol/L", 4),
        "dailyDeepSleepPercentage": (observations.Provenance("device-sensed", "device", "synthetic-sleep",
                                                             vendor="synthetic-research"), "%", 20),
        "Synthetic recovery share": (observations.Provenance("lab-report", "file", "th_files:synthetic-share"), "%", 30),
    }
    for name, (source, unit, base) in series.items():
        drafts = [observations.Draft(name_text=name, value_text=str(base + day / 10), unit_text=unit,
                                     observed_start=datetime(2026, 1, day, 8, tzinfo=UTC)) for day in (1, 2, 3)]
        await observations.ingest("1", drafts, source, user_tz="UTC")
    stored = await database("SELECT DISTINCT series_id, display, code FROM v_observation", log_sql=False)
    # The premise: one series of each kind. Only the coded one has a catalogue
    # name, and the `local:` one has no code either.
    assert len(stored) == 3 and sum(bool(r["display"]) for r in stored) == 1
    by_kind = {r["series_id"].split(":")[0]: r for r in stored}
    assert {"mirobody-device", "local"} <= set(by_kind) and not by_kind["local"]["code"]
    coded = next(r for r in stored if r["display"])

    service = HealthIndicatorsService(PostgresHealthQuery(), outside_note=False)
    catalogue = {r["series"]: r["indicator"] for r in (await service.envelope({"user_id": "1"})).data}
    assert set(catalogue) == {r["series_id"] for r in stored} and all(catalogue.values())
    # A coded series keeps the catalogue's name, not the one its report printed:
    # the name of the code a value in the reader's unit has (#390), here an
    # English reader's mg/dL, 2093-3, although the report printed mmol/L.
    named = standardize.display_unit(coded["code"], standardize.PROFILE_US)
    assert (named.code, named.unit) == ("2093-3", "mg/dL")
    assert catalogue[coded["series_id"]] == named.display != "Cholesterol, Total"

    envelope = await service.envelope({"user_id": "1"}, indicators=list(series), view=view)
    assert {(r["series"], r["indicator"]) for r in envelope.data} == set(catalogue.items())
    # What the model reads names each series one way too, the catalogue's way.
    listed = (await service.envelope({"user_id": "1"})).data
    shown = query.shown_names(listed)
    assert len(set(shown.values())) == 3 and all(shown.values())
    assert all(name in render_compact(envelope) for name in shown.values())


@pytest.mark.parametrize("language", ["en", "zh-CN"])
async def test_the_model_reads_each_series_once_and_nothing_the_report_printed(database, language):
    """A raw row carried three names for one series (LOINC's long name, the
    label, the report's own spelling), and a statistic of a converted reading
    read 5.482994956679169 beside the 5.48 of its raw row. Now each series is
    named once, by the name a person reads; what a report printed is the
    source's (`printed`), never the model's; a computed number carries no float
    noise; and the name the model reads selects the series it names."""
    from mirobody.agent.tools._render import render_compact
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query
    from mirobody.kernel.req_ctx import set_req_ctx

    labs = {
        "th_files:synthetic-us-panel": (datetime(2025, 3, 10, tzinfo=UTC), (
            ("Cholesterol, Total", "212", "mg/dL", "<200"), ("LDL Cholesterol", "138", "mg/dL", "<100"))),
        "th_files:synthetic-cn-panel": (datetime(2026, 6, 20, tzinfo=UTC), (
            ("总胆固醇", "4.90", "mmol/L", "3.0-5.18"), ("低密度脂蛋白胆固醇", "3.10", "mmol/L", "<3.37"))),
    }
    for ref, (day, rows) in labs.items():
        await observations.ingest("1", [observations.Draft(name_text=n, value_text=v, unit_text=u, ref_text=r,
                                                           observed_start=day) for n, v, u, r in rows],
                                  observations.Provenance("lab-report", "file", ref), user_tz="UTC")
    # A device export writes floats: 20.583333333333332.
    await observations.ingest("1", [observations.Draft(name_text="dailyRemSleepPercentage", value_text=str(20.25 + d / 3),
                                                       unit_text="%", observed_start=datetime(2026, 6, d, 7, tzinfo=UTC))
                                    for d in range(1, 6)],
                              observations.Provenance("device-sensed", "device", "synthetic-watch",
                                                      vendor="synthetic-research"), user_tz="UTC")
    service = HealthIndicatorsService(PostgresHealthQuery(reported=False), outside_note=False)
    every = ["2093-3", "13457-7", "dailyRemSleepPercentage"]
    # The lab whose unit the reader does not read cholesterol in is converted
    # away (#390): the US lab's mg/dL for a Chinese reader, the Chinese lab's
    # mmol/L for an English one.
    converted_away = {"zh-CN": ("mg/dL", "212", "138", "<200", "<100"),
                      "en": ("mmol/L", "4.90", "3.10", "3.0-5.18", "<3.37")}[language]
    printed = ("Cholesterol, Total", "LDL Cholesterol", *converted_away)
    with set_req_ctx({"language": language}):
        listed = (await service.envelope({"user_id": "1"})).data
        shown = query.shown_names(listed)
        assert len(listed) == 3 and len(set(shown.values())) == 3
        assert shown[("series", next(r["series"] for r in listed if r["system"] == "mirobody-device"))] == (
            "REM睡眠比例" if language == "zh-CN" else "Daily REM Sleep Percentage")
        for view in ("raw", "latest", "stats", "day", "month", "trend"):
            envelope = await service.envelope({"user_id": "1"}, indicators=every, view=view)
            text = render_compact(envelope)
            assert all(name in text for name in shown.values()), view
            assert not any(word in text for word in printed), view
            assert not re.search(r"\d\.\d{7,}", text), view
            for sid in {r["series"] for r in envelope.data}:
                named = {(r["indicator"], r.get("label"), r["system"], r["code"])
                         for r in envelope.data if r["series"] == sid}
                assert len(named) == 1, (view, named)
        # The name read is a name to ask by.
        for (_kind, sid), name in shown.items():
            again = (await service.envelope({"user_id": "1"}, indicators=[name], view="stats")).data
            assert [r["series"] for r in again] == [sid], name
    raw = (await service.envelope({"user_id": "1"}, indicators=["2093-3"])).data
    assert {r["printed"]["name"] for r in raw} == {"Cholesterol, Total", "总胆固醇"}


def test_trend_citation_definition_tracks_its_actual_daily_input_without_values():
    from mirobody.collect.citations import aggregate_definition, aggregate_key

    row = {"indicator": "Synthetic trend", "series": "synthetic:trend", "first_date": "2026-01-02",
           "last_date": "2026-01-04", "first_third_mean": 12.0, "last_third_mean": 18.0, "direction": "up"}
    detail = aggregate_definition("trend", "trend", row, "2026-01-01", "2026-12-31")
    assert detail == {"view": "trend", "series": "synthetic:trend", "indicator": "Synthetic trend",
                      "basis": "day_authority", "from": "2026-01-02", "to": "2026-01-04"}
    stats = aggregate_definition("stats", "stats", row, "2026-01-02", "2026-01-04")
    assert aggregate_key(detail) != aggregate_key(stats)


@pytest.mark.parametrize("same_instant", [False, True], ids=["latest-time", "latest-id"])
async def test_trend_citations_resolve_daily_contributors_live_and_keep_ownership(database, same_instant):
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService
    from mirobody.collect import citations, observations
    from mirobody.collect.query import PostgresHealthQuery

    samples = [(1, 8, "10"), (1, 8 if same_instant else 20, "14"),
               (2, 8, "20"), (2, 20, "99"), (3, 9, "30")]
    drafts = [observations.Draft(name_text="ALT", value_text=value, unit_text="U/L",
                               observed_start=datetime(2026, 1, day, hour, tzinfo=UTC),
                               source_record_id=f"synthetic-{index}")
              for index, (day, hour, value) in enumerate(samples)]
    provenance = observations.Provenance("lab-report", "file", "th_files:synthetic-trend-citations")
    report = await observations.ingest("1", drafts, provenance, user_tz="UTC")
    assert report.inserted == len(samples)
    await observations.ingest("2", [observations.Draft(name_text="ALT", value_text="77", unit_text="U/L",
        observed_start=datetime(2026, 1, 2, 22, tzinfo=UTC))], provenance, user_tz="UTC")
    [elected] = await database("SELECT series_id, local_date FROM v_observation WHERE id=:id",
                               {"id": report.ids[2]}, log_sql=False)
    await database("INSERT INTO th_day_authority(user_id,series_id,local_date,observation_id,rule,candidates) "
                   "VALUES ('1',:series,:day,:id,'synthetic-election',2)",
                   {"series": elected["series_id"], "day": elected["local_date"], "id": report.ids[2]}, log_sql=False)

    service = HealthIndicatorsService(PostgresHealthQuery(), outside_note=False)
    envelope = await service.envelope({"user_id": "1", "session_id": "synthetic-trend-thread"},
                                      indicators=["ALT"], start="2026-01-01", end="2026-01-03", view="trend")
    assert envelope.status == "ok"
    [trend] = envelope.data
    assert trend["n"] == 3
    rid = trend["rid"]
    [resolved] = await citations.resolve_rids("synthetic-trend-thread", "1", [rid])
    assert (resolved["view"], resolved["basis"], resolved["total"]) == ("trend", "day_authority", 3)
    assert [row["value"] for row in resolved["readings"]] == ["30", "20", "14"]
    assert (resolved["first_day"], resolved["last_day"]) == ("2026-01-01", "2026-01-03")
    assert await citations.resolve_rids("synthetic-trend-thread", "2", [rid]) == [{"rid": rid, "status": "unknown"}]
    assert await citations.resolve_rids("another-synthetic-thread", "1", [rid]) == [{"rid": rid, "status": "unknown"}]
    [stored] = await database("SELECT detail FROM th_chat_citation WHERE session_id=:session AND rid=:rid",
                              {"session": "synthetic-trend-thread", "rid": rid}, log_sql=False)
    assert set(stored["detail"]) == {"view", "series", "indicator", "basis", "from", "to"}

    stats_detail = citations.aggregate_definition("stats", "stats", trend, "2026-01-01", "2026-01-03")
    stats_key = citations.aggregate_key(stats_detail)
    stats_rids = await citations.mint_rids("synthetic-trend-thread", "1", [(stats_key, stats_detail)])
    assert stats_rids[stats_key] != rid
    [stats] = await citations.resolve_rids("synthetic-trend-thread", "1", [stats_rids[stats_key]])
    assert stats["total"] == len(samples)

    corrected = await observations.amend("1", report.ids[1], value_text="16")
    assert corrected and corrected != report.ids[1]
    [resolved] = await citations.resolve_rids("synthetic-trend-thread", "1", [rid])
    assert [row["value"] for row in resolved["readings"]] == ["30", "20", "16"]
    assert await observations.erase("1", ids=[report.ids[4]]) == 1
    [resolved] = await citations.resolve_rids("synthetic-trend-thread", "1", [rid])
    assert resolved["total"] == 2
    assert [row["value"] for row in resolved["readings"]] == ["20", "16"]


async def test_trend_citation_members_use_the_actual_capped_input_span(database):
    from datetime import timedelta
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService
    from mirobody.collect import citations, observations
    from mirobody.collect.query import PostgresHealthQuery

    first = datetime(2024, 1, 1, tzinfo=UTC)
    drafts = [observations.Draft(name_text="ALT", value_text=str(20 + i % 10), unit_text="U/L",
                               observed_start=first + timedelta(days=i)) for i in range(401)]
    report = await observations.ingest("1", drafts,
        observations.Provenance("lab-report", "file", "th_files:synthetic-capped-trend"), user_tz="UTC")
    assert report.inserted == len(drafts)
    envelope = await HealthIndicatorsService(PostgresHealthQuery(), outside_note=False).envelope(
        {"user_id": "1", "session_id": "synthetic-capped-thread"}, indicators=["ALT"], view="trend")
    [trend] = envelope.data
    assert trend["n"] == 400
    [resolved] = await citations.resolve_rids("synthetic-capped-thread", "1", [trend["rid"]])
    assert resolved["view"] == "trend"
    assert resolved["total"] == 400
    assert resolved["from"] == resolved["first_day"] == (first + timedelta(days=1)).date().isoformat()
    assert resolved["to"] == resolved["last_day"] == (first + timedelta(days=400)).date().isoformat()
    assert len(resolved["readings"]) == citations.MEMBERS_SHOWN


async def test_a_value_band_counts_readings_and_days_on_the_rows_own_basis(database):
    """The band is in the series' unit, the unit min/max/avg are in. Compared
    on printed values, 80 umol/L counted and 0.9 mg/dL (79.56 umol/L, the same
    creatinine) did not. A reading whose unit does not convert is not counted."""
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery
    from mirobody.kernel import query

    def at(day, hour=8):
        return datetime(2026, 1, day, hour, tzinfo=UTC)

    drafts = [observations.Draft(name_text=name, value_text=value, unit_text=unit, observed_start=when)
              for name, value, unit, when in (
                  ("ALT", "20", "U/L", at(1)), ("ALT", "45", "U/L", at(1, 20)), ("ALT", "50", "U/L", at(2)),
                  ("ALT", "10", "U/L", at(3)),
                  ("Creatinine", "80", "umol/L", at(1)), ("Creatinine", "0.9", "mg/dL", at(2)),
                  ("Albumin", "40", "g/L", at(1)), ("Albumin", "600", "umol/L", at(2)))]
    await observations.ingest("1", drafts, observations.Provenance("lab-report", "file", "th_files:synthetic-band"),
                              user_tz="UTC")
    store, window = PostgresHealthQuery(), query.Window(0, 0, "UTC")

    [alt] = await store.stats("1", query.Selection(indicators=("ALT",)), window, value_min=40)
    assert (alt["count"], alt["days"], alt["count_in_range"], alt["days_in_range"]) == (4, 3, 2, 2)
    [plain] = await store.stats("1", query.Selection(indicators=("ALT",)), window)
    assert plain["count_in_range"] is None and plain["days_in_range"] is None

    # An English reader reads creatinine in mg/dL (#390); 80 umol/L is 0.904 mg/dL.
    creatinine = query.Selection(indicators=("2160-0",))
    [both] = await store.stats("1", creatinine, window, value_min=0.89)
    assert both["unit"] == "mg/dL" and both["count_in_range"] == 2
    [neither] = await store.stats("1", creatinine, window, value_min=0.95)
    assert neither["count_in_range"] == 0

    # No molar mass joins albumin's g/dL to umol/L: the series reads in its
    # reference unit, g/dL (#390), and 600 umol/L is neither counted in the
    # band nor in any statistic.
    [albumin] = await store.stats("1", query.Selection(indicators=("1751-7",)), window, value_min=1)
    assert albumin["mixed_units"] and albumin["unit"] == "g/dL"
    assert (albumin["count_in_range"], albumin["unconverted"], albumin["min"]) == (1, 1, pytest.approx(4.0))


async def test_a_value_band_is_not_counted_over_steps_stored_as_increments(database):
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery

    drafts = [observations.Draft(name_text="steps", value_text="4000", unit_text="{#}",
                                 observed_start=datetime(2026, 1, 1, hour, tzinfo=UTC)) for hour in (8, 12, 18)]
    await observations.ingest("1", drafts, observations.Provenance("device-sensed", "device", "synthetic-steps",
                                                                   vendor="synthetic-research"), user_tz="UTC")
    envelope = await HealthIndicatorsService(PostgresHealthQuery(), outside_note=False).envelope(
        {"user_id": "1"}, indicators=["steps"], view="stats", value_min=10000)
    [row] = envelope.data
    assert row["code"] == "55423-8"
    assert row["count_in_range"] is None and row["days_in_range"] is None
    assert any(a.startswith("no band was counted for") for a in envelope.assumptions)


async def test_an_empty_window_names_the_readings_the_record_holds_elsewhere(database):
    """A window holding none of a series' readings is zero there, not a
    record without the series; the whole-record stats say where it is."""
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery

    drafts = [observations.Draft(name_text="ALT", value_text=str(20 + day), unit_text="U/L",
                                 observed_start=datetime(2026, 3, day, 8, tzinfo=UTC)) for day in (2, 9, 16)]
    await observations.ingest("1", drafts, observations.Provenance("lab-report", "file", "th_files:synthetic-elsewhere"),
                              user_tz="UTC")
    service = HealthIndicatorsService(PostgresHealthQuery(), outside_note=False)
    envelope = await service.envelope({"user_id": "1"}, indicators=["ALT"], start="2026-10-01", end="2026-10-07",
                                      view="day")
    assert envelope.meta.row_count == 0
    note = next(a for a in envelope.assumptions if a.startswith("0 readings"))
    assert "between 2026-10-01 and 2026-10-07" in note
    assert "has 3 from 2026-03-02 to 2026-03-16" in note
    assert not any("no indicator matched" in a for a in envelope.assumptions)

    missing = await service.envelope({"user_id": "1"}, indicators=["Ferritin"], start="2026-10-01",
                                     end="2026-10-07", view="day")
    assert any("no indicator matched" in a for a in missing.assumptions)


async def test_choosing_not_to_share_at_activation_revokes_the_creators_link(database):
    """A person who takes over the account a family member managed, and
    chooses not to share, ends that member's personal MCP link for good:
    raising the switch later must not bring the old URL back, the rule
    unsharing already keeps (#232). Before, activation only refused it."""
    from mirobody.user import activation, personal_mcp
    from mirobody.user import care_circle as cc

    # `hand_over` sets the password through pgcrypto, which this schema does not
    # see; identity stand-ins, like the encryption ones the fixture creates.
    await database("CREATE FUNCTION gen_salt(text, integer) RETURNS text LANGUAGE SQL AS $$SELECT $1$$")
    await database("CREATE FUNCTION crypt(text, text) RETURNS text LANGUAGE SQL AS $$SELECT $1$$")
    [creator] = await database("INSERT INTO health_app_user(is_del,email,tz) VALUES (false,'creator@example.invalid','UTC')"
                               " RETURNING id", log_sql=False)
    [member] = await database("INSERT INTO health_app_user(is_del,email,tz,managed_by)"
                              " VALUES (false,'managed@example.invalid','UTC',:c) RETURNING id",
                              {"c": creator["id"]}, log_sql=False)
    creator_id, member_id = int(creator["id"]), int(member["id"])
    circle = await cc.create_circle(creator_id)
    await cc.force_accept_managed_member(circle, member_id)
    secret, _ = await personal_mcp.mint(str(creator_id), str(member_id))
    assert await personal_mcp.authorize(secret) == str(member_id)

    taken = activation.Activation(id=1, member_id=member_id, email="member@example.invalid", created_by=creator_id,
                                  member_name="", creator_name="", expires_at=datetime.now(UTC))
    assert await activation.hand_over(None, taken, into=None, password="", access=cc.ACCESS_NONE) == member_id
    assert await personal_mcp.authorize(secret) == ""
    [link] = await database("SELECT revoked_by FROM th_personal_mcp_url", log_sql=False)
    assert link["revoked_by"] == "care_circle"

    assert await cc.set_health_access(member_id, circle, cc.ACCESS_VIEW)
    assert await personal_mcp.authorize(secret) == ""


@asynccontextmanager
async def _merge_pool(database):
    """A psycopg pool on the fixture's schema: `merge_accounts` takes a pool,
    not the engine `execute_query` runs on."""
    from psycopg_pool import AsyncConnectionPool
    from sqlalchemy.engine import make_url

    [row] = await database("SELECT current_schema() AS s", log_sql=False)
    pool = AsyncConnectionPool(make_url(DSN).set(drivername="postgresql").render_as_string(hide_password=False),
                               kwargs={"options": f"-c search_path={row['s']}"}, min_size=1, open=False)
    await pool.open()
    try:
        yield pool
    finally:
        await pool.close()


async def _account(database, email: str, managed_by: int | None = None) -> int:
    [row] = await database("INSERT INTO health_app_user(is_del,email,tz,managed_by) VALUES (false,:e,'UTC',:m)"
                           " RETURNING id", {"e": email, "m": managed_by}, log_sql=False)
    return int(row["id"])


@pytest.mark.parametrize("access", ["view", "none"])
async def test_activation_into_an_existing_account_carries_the_creators_link(database, access):
    """#232: a person who takes over a managed account by signing in to one
    they already had merges the two, and the creator's link went on naming the
    deleted account. It was refused even when they kept sharing, still listed
    as live, and missing from their own list of links that read their record.
    The link now follows the record, and their choice applies to it as it does
    when there is no account to merge into."""
    from mirobody.user import activation, personal_mcp
    from mirobody.user import care_circle as cc

    await database("CREATE FUNCTION gen_salt(text, integer) RETURNS text LANGUAGE SQL AS $$SELECT $1$$")
    await database("CREATE FUNCTION crypt(text, text) RETURNS text LANGUAGE SQL AS $$SELECT $1$$")
    creator_id = await _account(database, "creator@example.invalid")
    member_id = await _account(database, "managed@example.invalid", managed_by=creator_id)
    mom_id = await _account(database, "mom@example.invalid")
    circle = await cc.create_circle(creator_id)
    await cc.force_accept_managed_member(circle, member_id)
    secret, _ = await personal_mcp.mint(str(creator_id), str(member_id))

    taken = activation.Activation(id=1, member_id=member_id, email="mom@example.invalid", created_by=creator_id,
                                  member_name="", creator_name="", expires_at=datetime.now(UTC))
    choice = cc.ACCESS_VIEW if access == "view" else cc.ACCESS_NONE
    async with _merge_pool(database) as pool:
        assert await activation.hand_over(pool, taken, into=mom_id, password="", access=choice) == mom_id

    [link] = await database("SELECT subject_id, revoked_by FROM th_personal_mcp_url", log_sql=False)
    assert link["subject_id"] == str(mom_id)
    if access == "view":
        assert link["revoked_by"] is None
        assert await personal_mcp.authorize(secret) == str(mom_id)
        assert [r["subject_id"] for r in (await personal_mcp.listed(str(creator_id)))["made"]] == [str(mom_id)]
        assert [r["creator_id"] for r in (await personal_mcp.listed(str(mom_id)))["holders"]] == [str(creator_id)]
    else:
        assert link["revoked_by"] == "care_circle"
        assert await personal_mcp.authorize(secret) == ""
        assert await cc.set_health_access(mom_id, circle, cc.ACCESS_VIEW)
        assert await personal_mcp.authorize(secret) == ""


async def test_account_merge_keeps_one_unrevoked_link_per_creator_and_record(database):
    """`th_personal_mcp_url` allows one unrevoked link per (creator, subject),
    expired or not. A creator holding links to both records keeps the one that
    expires later; links the closed account made, and the surviving account's
    link to the closed one, are revoked and stay where they were."""
    from mirobody.user import personal_mcp
    from mirobody.user import care_circle as cc
    from mirobody.user.account_merge import merge_accounts

    creator_id = await _account(database, "creator@example.invalid")
    member_id = await _account(database, "managed@example.invalid", managed_by=creator_id)
    mom_id = await _account(database, "mom@example.invalid")
    circle = await cc.create_circle(creator_id)
    await cc.force_accept_managed_member(circle, member_id)
    await database("INSERT INTO care_circle_members (care_circle_id, user_id, role, status, health_access)"
                   " VALUES (:c, :u, :role, :status, :access)",
                   {"c": circle, "u": mom_id, "role": cc.ROLE_MEMBER, "status": cc.STATUS_ACCEPTED,
                    "access": cc.ACCESS_VIEW}, log_sql=False)
    kept, _ = await personal_mcp.mint(str(creator_id), str(member_id))
    await personal_mcp.mint(str(creator_id), str(mom_id))
    await database("UPDATE th_personal_mcp_url SET expires_at = now() - interval '1 day' WHERE subject_id = :s",
                   {"s": str(mom_id)}, log_sql=False)
    await personal_mcp.mint(str(member_id), str(member_id))
    await personal_mcp.mint(str(member_id), str(creator_id))
    await personal_mcp.mint(str(mom_id), str(member_id))

    async with _merge_pool(database) as pool:
        affected, err = await merge_accounts(pool, losing_user_id=member_id, winning_user_id=mom_id,
                                             reason="activation")
    assert err is None
    assert affected["th_personal_mcp_url"] == 5

    rows = await database("SELECT creator_id, subject_id, revoked_by FROM th_personal_mcp_url ORDER BY id",
                          log_sql=False)
    c, m, w = str(creator_id), str(member_id), str(mom_id)
    assert [(r["creator_id"], r["subject_id"], r["revoked_by"]) for r in rows] == [
        (c, w, None),
        (c, w, "account_merge"),
        (m, m, "account_merge"),
        (m, c, "account_merge"),
        (w, m, "account_merge"),
    ]
    assert await personal_mcp.authorize(kept) == w


async def test_a_chinese_request_names_coded_readings_in_chinese(database):
    """#231: a Chinese report's readings were coded, and the indicator list then
    named them by LOINC's long name only. The list's rows keep `indicator` (what
    callers select by) and gain `label` and `facets` in the request's language."""
    pytest.importorskip("fastapi")
    from mirobody.agent.tools._render import render_rest
    from mirobody.collect import observations
    from mirobody.server.routers.indicator_router import _service
    from mirobody.kernel.req_ctx import set_req_ctx

    at = datetime(2026, 7, 23, tzinfo=UTC)
    report = await observations.ingest("1", [
        observations.Draft(name_text="低密度脂蛋白胆固醇", value_text="2.85", unit_text="mmol/L", observed_start=at),
        observations.Draft(name_text="糖化血红蛋白", value_text="5.6", unit_text="%", observed_start=at),
        observations.Draft(name_text="某自定义指标", value_text="1", unit_text="", observed_start=at),
    ], observations.Provenance("lab-report", "file", "th_files:synthetic-zh-names"), user_tz="UTC")
    assert report.inserted == 3

    with set_req_ctx({"language": "zh-CN"}):
        chinese = render_rest(await _service.envelope({"user_id": "1"}))["rows"]
    english = render_rest(await _service.envelope({"user_id": "1"}))["rows"]

    by_code = {r["code"]: r for r in chinese if r.get("code")}
    assert by_code["22748-8"]["label"] == "低密度脂蛋白胆固醇"
    assert by_code["4548-4"]["label"] == "糖化血红蛋白（HbA1c）"
    assert by_code["22748-8"]["indicator"] == "Cholesterol in LDL [Moles/volume] in Serum or Plasma"
    assert by_code["22748-8"]["facets"] == {"specimen": "血清/血浆", "property": "物质的量浓度"}
    # An English reader reads LDL in mg/dL, so the series is named by the mass
    # code (#390), one no reading of this person carries; asking by that name
    # or that code still finds it.
    english_by_code = {r["code"]: r for r in english if r.get("code")}
    assert english_by_code["13457-7"]["label"] == "LDL cholesterol, Blood"
    assert english_by_code["13457-7"]["facets"]["specimen"] == "Serum or Plasma"
    assert english_by_code["13457-7"]["unit"] == "mg/dL"
    ldl_series = english_by_code["13457-7"]["series"]
    for selector in (english_by_code["13457-7"]["indicator"], "13457-7", "LDL cholesterol, Blood"):
        again = render_rest(await _service.envelope({"user_id": "1"}, indicators=[selector], view="latest"))["rows"]
        assert [r["series"] for r in again] == [ldl_series], selector
    # An uncoded reading already reads as it was printed; it gets no label.
    assert not any("label" in r or "facets" in r for r in chinese if not r.get("code"))


async def test_a_cite_names_its_reading_in_the_readers_language(database):
    """#231: the indicator list named a coded reading in Chinese and the cite on
    the same number, in the answer beside it, still said LOINC's English. A
    reading cite and an aggregate cite both carry `label` for a Chinese request.
    An English one carries LOINC's consumer name, which 8480-6 does not have, so
    there it keeps the long name."""
    from mirobody.collect import citations, observations
    from mirobody.kernel.req_ctx import set_req_ctx

    at = datetime(2026, 7, 23, tzinfo=UTC)
    report = await observations.ingest("1", [
        observations.Draft(name_text="Systolic Blood Pressure", value_text="118", unit_text="mm[Hg]", observed_start=at),
    ], observations.Provenance("lab-report", "file", "th_files:synthetic-cite-names"), user_tz="UTC")
    [row] = await database("SELECT id, series_id, display FROM v_observation", log_sql=False)
    detail = {"view": "stats", "series": row["series_id"], "indicator": row["display"],
              "from": "2026-07-23", "to": "2026-07-23"}
    keys = [citations.reading_key(report.ids[0]), citations.aggregate_key(detail)]
    rids = await citations.mint_rids("synthetic-cite-names", "1", [(keys[0], None), (keys[1], detail)])

    with set_req_ctx({"language": "zh-CN"}):
        reading, aggregate = await citations.resolve_rids("synthetic-cite-names", "1", [rids[k] for k in keys])
    assert reading["label"] == "收缩压" and reading["code"] == "8480-6"
    assert aggregate["label"] == "收缩压" and aggregate["indicator"] == row["display"]
    for cited in await citations.resolve_rids("synthetic-cite-names", "1", [rids[k] for k in keys]):
        assert "label" not in cited


async def test_a_failed_files_reason_is_said_in_the_language_of_the_page_reading_it(database):
    """#275: a failed file's reason was written once, in the language of the
    upload; switching the page to another language left it as written. The
    row keeps the reason as phrases and the files list says them in the
    reading request's language; a row from before phrases keeps its text."""
    from mirobody.collect.files.services.file_db_service import FileDbService
    from mirobody.kernel.req_ctx import set_req_ctx

    model_failed = [{"key": "document_not_read"}, {"key": "model_failed_to_load", "params": {"model": "glm-ocr"}}]
    await FileDbService.insert_file("1", "web_uploads/scan.png", "scan.png", "image/png", {
        "status": "failed", "error": "图片处理失败：无法读取文档：本地模型 glm-ocr 加载失败", "error_phrases": model_failed,
    }, created_source="test")
    # Extraction fails after the upload filed the row `completed` (#239).
    await FileDbService.insert_file("1", "web_uploads/lab.pdf", "lab.pdf", "application/pdf",
                                    {"status": "completed"}, created_source="test")
    await FileDbService.update_file_content("web_uploads/lab.pdf", {
        "status": "failed", "error": "indicator extraction failed: ...", "error_phrases": [
            {"key": "indicator_extraction_failed"}, {"key": "model_still_loading", "params": {"model": "minicpm5-2b"}}],
    })
    await FileDbService.insert_file("1", "web_uploads/old.pdf", "old.pdf", "application/pdf",
                                    {"status": "failed", "error": "PDF processing failed: InternalServerError"},
                                    created_source="test")

    async def reasons(language):
        with set_req_ctx({"language": language}):
            listed = await FileDbService.get_files_paginated("1")
        return {f["file_key"]: f["error"] for f in listed["files"]}

    english, chinese, japanese = await reasons("en"), await reasons("zh-CN"), await reasons("ja")
    assert english["web_uploads/scan.png"].startswith("could not read the document: the local model glm-ocr failed")
    assert chinese["web_uploads/scan.png"].startswith("无法读取文档：本地模型 glm-ocr 加载失败")
    assert japanese["web_uploads/scan.png"].startswith("ドキュメントを読み取れませんでした：ローカルモデル glm-ocr")
    assert chinese["web_uploads/lab.pdf"].startswith("指标提取失败：本地模型 minicpm5-2b 还在下载或加载中")
    assert japanese["web_uploads/lab.pdf"].startswith("指標の抽出に失敗しました：ローカルモデル minicpm5-2b")
    assert {english["web_uploads/old.pdf"], chinese["web_uploads/old.pdf"]} == {
        "PDF processing failed: InternalServerError"}


class _Storage:
    """The object store an upload writes to, kept in a dict."""

    def __init__(self, objects=None):
        self.objects = dict(objects or {})
        self.deleted = []

    async def get(self, key):
        return (self.objects[key], None) if key in self.objects else (None, "not found")

    async def delete(self, key):
        self.deleted.append(key)
        self.objects.pop(key, None)
        return None


def _upload_manager(monkeypatch, storage, file_keys):
    """A WebSocket upload manager whose processing stores `file_keys` and
    reads each as a report still being extracted, with no socket."""
    from mirobody.collect.files import file_upload_manager
    from mirobody.collect.files.services import file_processing_service

    monkeypatch.setattr(file_processing_service, "get_storage_client", lambda: storage)
    manager = file_upload_manager.WebSocketFileUploadManager()
    outcomes = iter([{"success": True, "type": "pdf", "file_key": key, "file_name": key.rsplit("/", 1)[-1],
                      "full_url": f"/files/{key}", "original_text": "Glucose 5.1 mmol/L", "extracting": True}
                     for key in file_keys])

    class Processor:
        async def process_single_file(self, **_):
            return next(outcomes)

    manager._file_processor = Processor()
    # The profile rebuilt after an upload is another subsystem's, and its task
    # would outlive this test's schema.
    monkeypatch.setattr(manager, "_start_profile_refresh", AsyncMock())
    return manager


def _sent_upload(name):
    return {"filename": name, "content": b"%PDF-1.4 synthetic", "content_type": "application/pdf", "size": 18}


async def test_deleting_an_upload_before_it_is_filed_cancels_it(database, monkeypatch):
    """#240: a delete of an upload still in flight matched no row, answered
    success with nothing deleted, and the upload was filed minutes later as a
    second copy. The delete now cancels it: nothing is filed, its stored
    object goes, and a delete that matches neither a file nor an upload is
    not a success."""
    from mirobody.collect.files.services import upload_state
    from mirobody.collect.files.services.file_processing_service import delete_all_files_from_message

    assert (await delete_all_files_from_message("m-none", "1"))["success"] is False

    storage = _Storage({"web_uploads/a.pdf": b"%PDF"})
    manager = _upload_manager(monkeypatch, storage, ["web_uploads/a.pdf"])
    manager.upload_sessions["m-1"] = {"user_id": "1", "session_id": "s-1", "query": ""}
    await upload_state.register("1", "m-1")
    # Another account naming the same message id cancels nothing of this one.
    assert (await delete_all_files_from_message("m-1", "2"))["success"] is False
    deleted = await delete_all_files_from_message("m-1", "1")
    assert deleted["success"] is True and deleted["cancelled"] is True and deleted["deleted_files"] == []

    await manager.process_files_async("c-1", "m-1", [_sent_upload("a.pdf")], "", "", False, "1")

    assert await database("SELECT file_key FROM th_files WHERE created_source_id = 'm-1'", log_sql=False) == []
    assert await database("SELECT * FROM th_upload", log_sql=False) == []
    assert storage.deleted == ["web_uploads/a.pdf"]
    assert manager.upload_sessions["m-1"]["status"] == "cancelled"


async def test_a_cancel_that_lands_while_the_rows_go_in_removes_them(database, monkeypatch):
    """The filing reads the cancel before inserting and again after: a delete
    that arrives between the two finds the rows inserted so far, and the
    cancel removes every one, the rows inserted after it included."""
    from mirobody.collect.files.services import upload_state
    from mirobody.collect.files.services.file_db_service import FileDbService
    from mirobody.collect.files.services.file_processing_service import delete_all_files_from_message

    keys = ["web_uploads/p1.pdf", "web_uploads/p2.pdf"]
    storage = _Storage(dict.fromkeys(keys, b"%PDF"))
    manager = _upload_manager(monkeypatch, storage, keys)
    manager.upload_sessions["m-2"] = {"user_id": "1", "session_id": "s-2", "query": ""}
    await upload_state.register("1", "m-2")
    insert = FileDbService.insert_file

    async def insert_then_delete_midway(*args, **kwargs):
        file_id = await insert(*args, **kwargs)
        if kwargs.get("file_key") == keys[0]:
            assert (await delete_all_files_from_message("m-2", "1"))["cancelled"] is True
        return file_id

    monkeypatch.setattr(FileDbService, "insert_file", insert_then_delete_midway)
    await manager.process_files_async("c-2", "m-2", [_sent_upload("p1.pdf"), _sent_upload("p2.pdf")], "", "",
                                      False, "1")

    rows = await database("SELECT file_key, is_del FROM th_files WHERE created_source_id = 'm-2' ORDER BY file_key",
                          log_sql=False)
    assert [(r["file_key"], r["is_del"]) for r in rows] == [(keys[0], True), (keys[1], True)]
    assert await database("SELECT * FROM th_upload", log_sql=False) == []
    assert sorted(set(storage.deleted)) == keys


async def test_a_file_reads_processing_until_its_readings_are_extracted(database, monkeypatch):
    """#239/#275: a file was filed `completed` before extraction ran, so the
    Data page read 已处理 with no readings until extraction finished or
    failed, ten minutes behind a local model still loading. It is filed
    `processing`; extraction's result turns it complete or failed, and a row
    a dead task left `processing` reads failed with why once it has sat
    untouched for an hour."""
    from mirobody.collect.files.handlers.pdf import PDFHandler
    from mirobody.collect.files.services.file_db_service import FileDbService
    from mirobody.kernel.req_ctx import set_req_ctx

    keys = ["web_uploads/r1.pdf", "web_uploads/r2.pdf"]
    manager = _upload_manager(monkeypatch, _Storage(), keys)
    manager.upload_sessions["m-3"] = {"user_id": "1", "session_id": "s-3", "query": ""}
    await manager.process_files_async("c-3", "m-3", [_sent_upload("r1.pdf"), _sent_upload("r2.pdf")], "", "",
                                      False, "1")

    async def listed():
        with set_req_ctx({"language": "en"}):
            files = (await FileDbService.get_files_paginated("1"))["files"]
        return {f["file_key"]: (f["upload_status"], f["error"]) for f in files}

    assert await listed() == dict.fromkeys(keys, ("processing", ""))
    await PDFHandler()._update_file_indicators(keys[0], "", 3)
    await database("UPDATE th_files SET updated_at = now() - interval '2 hours' WHERE file_key = :k",
                   {"k": keys[1]}, log_sql=False)
    status = await listed()
    assert status[keys[0]] == ("complete", "")
    assert status[keys[1]][0] == "failed" and status[keys[1]][1].startswith("processing stopped before it finished")


class _Extractor:
    """Indicator extraction that writes one reading for the file it reads,
    running `during` while the model would be reading it."""

    def __init__(self, during=None):
        self.during = during
        self.extracted = False

    async def probe_report_date(self, original_text):
        return "2026-03-01"

    async def extract_indicators_from_text(self, original_text, user_id, file_key, report_date=None, message_id=None):
        from mirobody.collect import observations
        from mirobody.collect.files.services.indicator_extractor import Filed
        from mirobody.collect.files.services.report_date import file_source_ref

        self.extracted = True
        if self.during:
            await self.during()
        report = await observations.ingest(str(user_id), [observations.Draft(
            name_text="Glucose", value_text="5.1", unit_text="mmol/L", observed_start=datetime(2026, 3, 1, tzinfo=UTC),
        )], observations.Provenance("lab-report", "file", file_source_ref(file_key)), user_tz="UTC")
        return Filed(indicators=[{"original_indicator": "Glucose"}], answer={"indicators": []},
                     stored=report.inserted, report=None)


async def test_no_reading_outlives_a_file_deleted_while_it_was_extracted(database, monkeypatch):
    """#241: deleting a filed file erased its readings once, in the
    background, and extraction then wrote its own without checking that the
    file still existed, so they outlived it. Extraction checks before
    writing and again after: a file deleted before is not read, and one
    deleted while the model read it loses what was written."""
    from mirobody.collect.files.handlers import base
    from mirobody.collect.files.handlers.pdf import PDFHandler
    from mirobody.collect.files.services.file_db_service import FileDbService
    from mirobody.collect.files.services.file_processing_service import delete_files_from_message, erase_extracted

    monkeypatch.setattr(base, "wait_until_loaded", AsyncMock())
    for key in ("web_uploads/before.pdf", "web_uploads/during.pdf", "web_uploads/kept.pdf"):
        await FileDbService.insert_file("1", key, key, "application/pdf", {"status": "processing"},
                                        created_source="data", created_source_id="m-4")

    async def delete(key):
        # The delete's background erase, awaited: it runs before the write.
        monkeypatch.setattr("mirobody.collect.files.services.file_processing_service._start_background_cascade_delete",
                            lambda message_id, deleted: None)
        await delete_files_from_message("m-4", [key], "1")
        await erase_extracted("m-4", [({"file_key": key, "scene": "report"}, "1")])

    monkeypatch.setattr("mirobody.collect.files.services.file_processing_service.get_storage_client", lambda: _Storage())
    await delete("web_uploads/before.pdf")
    before = _Extractor()
    await PDFHandler(indicator_extractor=before)._async_extract_indicators("Glucose 5.1", 1, "before.pdf",
                                                                           "web_uploads/before.pdf")
    during = _Extractor(during=lambda: delete("web_uploads/during.pdf"))
    await PDFHandler(indicator_extractor=during)._async_extract_indicators("Glucose 5.1", 1, "during.pdf",
                                                                           "web_uploads/during.pdf")
    kept = _Extractor()
    await PDFHandler(indicator_extractor=kept)._async_extract_indicators("Glucose 5.1", 1, "kept.pdf",
                                                                         "web_uploads/kept.pdf")

    assert before.extracted is False and during.extracted is True
    rows = await database("SELECT source_ref FROM th_observation", log_sql=False)
    assert [r["source_ref"] for r in rows] == ["th_files:web_uploads/kept.pdf"]
    kept_row = await FileDbService.get_file_by_key("web_uploads/kept.pdf")
    assert kept_row["file_content"]["status"] == "completed"


async def test_reprocessing_a_file_replaces_its_readings(database, monkeypatch):
    """#239: a failed file could only be deleted and uploaded again. Reprocess
    erases what was read from it, turns the row `processing` and reads the
    stored bytes again; it refuses a file still being processed, a genotype
    file, and one whose stored object is gone."""
    from mirobody.collect import observations
    from mirobody.collect.files.services import file_processing_service as fps
    from mirobody.collect.files.services.file_db_service import FileDbService
    from mirobody.kernel import tasks

    storage = _Storage({"web_uploads/failed.pdf": b"%PDF-1.4 synthetic"})
    monkeypatch.setattr(fps, "get_storage_client", lambda: storage)
    started = []

    async def read_again(**kwargs):
        started.append(kwargs)

    monkeypatch.setattr(fps, "process_files_async", read_again)
    monkeypatch.setattr(tasks, "spawn", lambda coroutine, **_: started.append(coroutine))
    await FileDbService.insert_file("1", "web_uploads/failed.pdf", "failed.pdf", "application/pdf", {
        "status": "failed", "error": "indicator extraction failed", "content_type": "application/pdf",
        "original_filename": "failed.pdf", "date_source": "manual", "report_date": "2026-02-01 00:00:00",
    }, created_source="data", created_source_id="m-5")
    await observations.ingest("1", [observations.Draft(name_text="Glucose", value_text="9.9", unit_text="mmol/L",
                                                       observed_start=datetime(2026, 2, 1, tzinfo=UTC))],
                              observations.Provenance("lab-report", "file", "th_files:web_uploads/failed.pdf"),
                              user_tz="UTC")

    row = await FileDbService.get_file_by_key("web_uploads/failed.pdf")
    assert await fps.reprocess_file(row, "1") is None
    await started.pop(0)
    [call] = started
    assert call["msg_id"] == "reprocess:web_uploads/failed.pdf" and call["user_id"] == "1"
    assert call["files_data"][0]["content_bytes"] == b"%PDF-1.4 synthetic"
    assert call["files_data"][0]["file_name"] == "failed.pdf"
    assert await database("SELECT id FROM th_observation", log_sql=False) == []
    content = (await FileDbService.get_file_by_key("web_uploads/failed.pdf"))["file_content"]
    assert (content["status"], content["error"], content["date_source"]) == ("processing", "", "manual")

    row = await FileDbService.get_file_by_key("web_uploads/failed.pdf")
    assert await fps.reprocess_file(row, "1") == "processing"
    assert await fps.reprocess_file({**row, "scene": "genetic"}, "1") == "genetic"
    storage.objects.clear()
    await FileDbService.update_file_content("web_uploads/failed.pdf", {"status": "failed"})
    assert await fps.reprocess_file(await FileDbService.get_file_by_key("web_uploads/failed.pdf"), "1") == "missing"


async def test_a_new_account_refuses_a_token_minted_before_it_existed(database, monkeypatch):
    """A database made again (`docker compose down -v`) numbers its accounts
    from 1 again, and `.env` keeps the JWT key. A browser's token for the old
    id was accepted for the new account that took that id; and the server,
    asked for it before anyone signed up, remembered the id as closed and
    refused the new account's own tokens until a restart (1.6.0)."""
    import time

    from mirobody.user import user as user_module

    monkeypatch.setattr(user_module, "_active", {})
    monkeypatch.setattr(user_module, "_closed", set())
    monkeypatch.setattr(user_module, "_valid_after", {})
    before = time.time() - 3600  # a token from the install before
    [row] = await database("SELECT COALESCE(MAX(id), 0) + 1 AS id FROM health_app_user", log_sql=False)
    assert await user_module.is_active_account(int(row["id"]), before) is False  # nobody has that id yet
    [account] = await database("INSERT INTO health_app_user(is_del,email,tz) VALUES (false,'new@example.invalid','UTC')"
                               " RETURNING id", log_sql=False)
    assert int(account["id"]) == int(row["id"])
    assert await user_module.is_active_account(account["id"], before) is False
    assert await user_module.is_active_account(account["id"], time.time()) is True


async def test_device_sleep_in_ms_reads_in_loinc_units_across_every_view(database):
    """#296: device sleep durations arrive in `ms` (`dailyTotalSleepTime` 93832-4,
    `dailySleepDuration` 103213-5, `dailyDeepSleep` 93831-6), while clinical HRV
    SDNN (`hrvSDNN` 112429-6) declares `ms` in LOINC. `PostgresHealthQuery`
    answers sleep duration and duration in bed in `h`, deep sleep in `min`, and
    HRV in `ms` across trend, stats, bands, buckets, readings, latest, catalogue
    and CSV export, while `printed` preserves the device's verbatim `ms`."""
    from mirobody.agent.tools._render import render_compact
    from mirobody.agent.tools.health_indicators_service import HealthIndicatorsService
    from mirobody.collect import observations
    from mirobody.collect.query import PostgresHealthQuery, export_row

    prov = observations.Provenance("device-sensed", "device", "device:garmin", vendor="garmin")
    drafts = []
    for day, asleep_ms in ((1, 25_200_000), (2, 24_533_700), (3, 23_256_000)):
        at = datetime(2026, 9, day, 7, tzinfo=UTC)
        drafts += [
            observations.Draft(name_text="dailyTotalSleepTime", value_text=str(asleep_ms), unit_text="ms", observed_start=at),
            observations.Draft(name_text="dailySleepDuration", value_text="27000000", unit_text="ms", observed_start=at),
            observations.Draft(name_text="dailyDeepSleep", value_text="7200000", unit_text="ms", observed_start=at),
            observations.Draft(name_text="hrvSDNN", value_text="42", unit_text="ms", observed_start=at),
        ]
    await observations.ingest("1", drafts, prov, user_tz="UTC")
    # An ECG report prints QT in ms while LOINC's 8634-8 declares s: printed by
    # a report, so not a storage unit, and `device_only` must say so in SQL.
    await observations.ingest("1", [observations.Draft(
        name_text="QT间期", value_text="400", unit_text="ms", observed_start=datetime(2026, 9, 2, 9, tzinfo=UTC),
    )], observations.Provenance("lab-report", "file", "th_files:synthetic-ecg"), user_tz="UTC")

    reader = PostgresHealthQuery()
    service = HealthIndicatorsService(reader, outside_note=False)

    stats_env = await service.envelope(
        {"user_id": "1"},
        indicators=["dailyTotalSleepTime", "dailySleepDuration", "dailyDeepSleep", "hrvSDNN"],
        view="stats",
        value_min=7.0,
    )
    by_code = {r["code"]: r for r in stats_env.data}
    assert (by_code["93832-4"]["unit"], by_code["93832-4"]["days_in_range"]) == ("h", 1)
    assert by_code["93832-4"]["avg"] == pytest.approx((25_200_000 + 24_533_700 + 23_256_000) / 3 / 3_600_000, rel=1e-5)
    assert float(by_code["93832-4"]["last"]) == pytest.approx(6.46)
    assert (by_code["103213-5"]["unit"], by_code["103213-5"]["avg"]) == ("h", pytest.approx(7.5))
    assert (by_code["93831-6"]["unit"], by_code["93831-6"]["avg"]) == ("min", pytest.approx(120.0))
    assert (by_code["112429-6"]["unit"], by_code["112429-6"]["avg"]) == ("ms", pytest.approx(42.0))
    assert "24533700" not in render_compact(stats_env)

    ecg_env = await service.envelope({"user_id": "1"}, indicators=["8634-8"], view="stats")
    assert [(r["unit"], r["avg"]) for r in ecg_env.data] == [("ms", pytest.approx(400.0))]

    trend_env = await service.envelope({"user_id": "1"}, indicators=["93832-4"], view="trend")
    assert trend_env.data[0]["unit"] == "h"

    latest_env = await service.envelope({"user_id": "1"}, indicators=["93832-4"], view="latest")
    [latest] = latest_env.data
    assert latest["unit"] == "h" and float(latest["value"]) == pytest.approx(6.46)
    assert (latest["printed"]["value"], latest["printed"]["unit"]) == ("23256000", "ms")

    records = await reader.records("1", keywords="dailyTotalSleepTime", limit=5)
    exported = export_row(records["rows"][0])
    assert (exported["unit"], exported["printed_value"], exported["printed_unit"]) == ("h", "23256000", "ms")


# ══ #301: a batch's repeated card value, stored once ════════════════════════


async def _batch_file_row(database, *, file_key: str, batch_id: str) -> None:
    """A `th_files` row that `retract_batch_duplicates`' `_SELECT_BATCH_FILES`
    can find: the one column it keys on (`created_source_id`) plus what the
    table requires."""
    await database(
        "INSERT INTO th_files (user_id, file_key, created_source, created_source_id, scene) "
        "VALUES ('1', :file_key, 'data', :batch_id, 'report')",
        {"file_key": file_key, "batch_id": batch_id}, log_sql=False,
    )


async def _batch_source_refs(database, prefix: str) -> list:
    rows = await database(
        "SELECT source_ref FROM v_observation WHERE user_id = '1' AND source_ref LIKE :pattern ORDER BY source_ref",
        {"pattern": f"th_files:{prefix}%"}, log_sql=False,
    )
    return [r["source_ref"] for r in rows]


async def test_a_batch_card_value_on_three_files_is_retracted_to_one(database):
    """#301: a smart scale's weight card, printed again on two more
    screenshots of the SAME upload, landed as three visible rows -- a
    reading's identity (`prepare`'s fingerprint) never includes anything
    beyond "this file" (`source_ref`). `retract_batch_duplicates` keeps the
    earliest and retracts the rest."""
    from mirobody.collect import observations
    from mirobody.collect.files.services import indicator_store

    batch_id = "synthetic-301-batch-same"
    at = datetime(2026, 3, 1, 8, 0, 0, tzinfo=UTC)
    for i in range(3):
        file_key = f"synthetic-301-same-{i}"
        await _batch_file_row(database, file_key=file_key, batch_id=batch_id)
        await indicator_store.save_indicators_to_db(
            "1", [{"original_indicator": "脂肪", "value": "18.2", "unit": "kg", "detection_method": "wearable"}],
            at, "extracted", file_key,
        )
    retracted = await observations.retract_batch_duplicates("1", batch_id)
    assert retracted == 2
    assert await _batch_source_refs(database, "synthetic-301-same-") == ["th_files:synthetic-301-same-0"]
    # Idempotent: a second sweep over the same, now-already-swept batch finds
    # nothing left to retract (`v_observation` already hides the first two).
    assert await observations.retract_batch_duplicates("1", batch_id) == 0


async def test_separate_upload_batches_each_keep_their_own_reading(database):
    """The sweep is scoped to one `batch_id`: a re-upload of the same
    screenshot in a SEPARATE batch is never compared against the first, so
    both stay -- a repeat upload is not a duplicate card."""
    from mirobody.collect import observations
    from mirobody.collect.files.services import indicator_store

    at = datetime(2026, 3, 2, 8, 0, 0, tzinfo=UTC)
    for i in range(2):
        batch_id = f"synthetic-301-batch-separate-{i}"
        file_key = f"synthetic-301-separate-{i}"
        await _batch_file_row(database, file_key=file_key, batch_id=batch_id)
        await indicator_store.save_indicators_to_db(
            "1", [{"original_indicator": "脂肪", "value": "18.2", "unit": "kg", "detection_method": "wearable"}],
            at, "extracted", file_key,
        )
        assert await observations.retract_batch_duplicates("1", batch_id) == 0
    assert await _batch_source_refs(database, "synthetic-301-separate-") == [
        "th_files:synthetic-301-separate-0", "th_files:synthetic-301-separate-1",
    ]


async def test_a_batch_with_two_different_card_values_keeps_both(database):
    """Same batch, same name and time, a DIFFERENT value: the fat and muscle
    cards of one scale screen never collapse into each other."""
    from mirobody.collect import observations
    from mirobody.collect.files.services import indicator_store

    batch_id = "synthetic-301-batch-different"
    at = datetime(2026, 3, 3, 8, 0, 0, tzinfo=UTC)
    for i, value in enumerate(("18.2", "18.4")):
        file_key = f"synthetic-301-different-{i}"
        await _batch_file_row(database, file_key=file_key, batch_id=batch_id)
        await indicator_store.save_indicators_to_db(
            "1", [{"original_indicator": "脂肪", "value": value, "unit": "kg", "detection_method": "wearable"}],
            at, "extracted", file_key,
        )
    assert await observations.retract_batch_duplicates("1", batch_id) == 0
    assert await _batch_source_refs(database, "synthetic-301-different-") == [
        "th_files:synthetic-301-different-0", "th_files:synthetic-301-different-1",
    ]


async def test_a_batch_with_no_printed_date_shares_one_fallback_and_dedupes(database):
    """A prerequisite for the sweep: `resolve_report_date`'s fallback is "now"
    PER FILE, so two screenshots with no printed date would land a tick apart
    and never match on `observed_start`. `report_date._batch_fallback_now`
    resolves it once for the batch; both files land on the same instant and
    the sweep then sees one card value, not two."""
    from mirobody.collect import observations
    from mirobody.collect.files.services import indicator_store, report_date

    batch_id = "synthetic-301-batch-nodate"
    report_date._BATCH_FALLBACK_NOW.pop(batch_id, None)
    try:
        for i in range(2):
            file_key = f"synthetic-301-nodate-{i}"
            await _batch_file_row(database, file_key=file_key, batch_id=batch_id)
            start, source = await report_date.resolve_report_date("1", "", message_id=batch_id)
            assert source == "upload_time"
            await indicator_store.save_indicators_to_db(
                "1", [{"original_indicator": "脂肪", "value": "18.2", "unit": "kg", "detection_method": "wearable"}],
                start, source, file_key,
            )
        assert await observations.retract_batch_duplicates("1", batch_id) == 1
        assert await _batch_source_refs(database, "synthetic-301-nodate-") == ["th_files:synthetic-301-nodate-0"]
    finally:
        report_date._BATCH_FALLBACK_NOW.pop(batch_id, None)


async def test_the_text_of_a_file_deleted_while_it_was_read_is_not_written(database):
    """The handler writes a file's text to its row as soon as it is read, so
    the agent can read a chat attachment before extraction finishes. That one
    statement had no `is_del` guard: a delete during extraction left the
    extracted text on the deleted row."""
    from mirobody.collect.files.handlers.base import BaseFileHandler
    from mirobody.collect.files.handlers.text import TextHandler

    for key, deleted in (("kept.txt", False), ("deleted.txt", True)):
        await database("INSERT INTO th_files(user_id,file_name,file_key,created_source,is_del) "
                       "VALUES ('1',:key,:key,'test',:deleted)", {"key": key, "deleted": deleted}, log_sql=False)
        handler = TextHandler.__new__(TextHandler)
        await BaseFileHandler._save_original_text_to_db(handler, file_key=key, original_text="LDL 3.1 mmol/L",
                                                        text_length=14, content_hash="h")
    rows = await database("SELECT file_key, original_text, text_length FROM th_files ORDER BY file_key", log_sql=False)
    assert {r["file_key"]: (r["original_text"], r["text_length"]) for r in rows} == {
        "deleted.txt": (None, 0), "kept.txt": ("LDL 3.1 mmol/L", 14)}


async def _asked_with_files(database, question_id, keys, *, user_id="1", subject_id=None, session_id="s-files",
                            minute=0):
    """A turn as `chat/turn.py` stores it: the words, the files, the answer."""
    from mirobody.agent.chat.message import save_message
    from mirobody.collect import SOURCE_ASK, FileDbService

    await FileDbService.insert_files_batch(user_id, [
        {"file_key": key, "file_name": key.rsplit("/", 1)[-1], "file_type": "image/jpeg", "file_size": 1024}
        for key in keys], scene="report", created_source=SOURCE_ASK, created_source_id=question_id,
        query_user_id=subject_id)
    await save_message(user_id, user_id, f"about {question_id}", "user", session_id, "web", msg_id=question_id)
    await save_message(user_id, user_id, [{"type": "text", "text": "read"}], "assistant", session_id, "web",
                       msg_id=f"{question_id}-answer", question_id=question_id)
    await database("UPDATE th_messages SET created_at = :at WHERE id IN (:q, :a)",
                   {"at": datetime(2026, 1, 1, 0, minute, tzinfo=UTC), "q": question_id, "a": f"{question_id}-answer"},
                   log_sql=False)


async def test_a_reopened_conversation_shows_the_files_each_question_was_sent_with(database, monkeypatch):
    """A turn stored the question's words and nothing of its attachments, so a
    question about a photo was reopened without the photo."""
    from mirobody.agent.chat import message

    signed = AsyncMock(side_effect=lambda key, content_type: f"/files/{key}?as={content_type}")
    monkeypatch.setattr(message, "regenerate_file_url", signed)
    await _asked_with_files(database, "q-1", ["uploads/b.jpg", "uploads/a.jpg"])
    await _asked_with_files(database, "q-2", [], minute=1)
    await _asked_with_files(database, "q-3", ["uploads/c.jpg", "uploads/gone.jpg"], minute=2)
    await _asked_with_files(database, "q-other", ["uploads/other.jpg"], session_id="s-other")
    await database("UPDATE th_files SET is_del = true WHERE file_key = 'uploads/gone.jpg'", log_sql=False)
    await database("UPDATE th_files SET file_name = 'LDL_report.jpg' WHERE file_key = 'uploads/b.jpg'",
                   log_sql=False)  # what extraction does once it has read the file
    # Another account's file under the same question id is not this one's.
    await database("INSERT INTO th_files(user_id,file_name,file_key,created_source,created_source_id) "
                   "VALUES ('2','x.jpg','uploads/x.jpg','ask','q-2')", log_sql=False)

    history = await message.get_chat_history("1", "s-files")

    assert [(m["id"], m["role"], m["messageType"]) for m in history] == [
        ("q-1_files", "user", "file"), ("q-1", "user", "text"), ("q-1-answer", "assistant", "text"),
        ("q-2", "user", "text"), ("q-2-answer", "assistant", "text"),
        ("q-3_files", "user", "file"), ("q-3", "user", "text"), ("q-3-answer", "assistant", "text")]
    first, third = history[0]["content_dict"]["files"], history[5]["content_dict"]["files"]
    assert [f["file_key"] for f in first] == ["uploads/b.jpg", "uploads/a.jpg"]  # as attached
    assert [f["file_key"] for f in third] == ["uploads/c.jpg"]
    assert {k: first[0][k] for k in ("file_name", "type", "file_size", "url_full")} == {
        "file_name": "b.jpg", "type": "image/jpeg", "file_size": 1024,
        "url_full": "/files/uploads/b.jpg?as=image/jpeg"}
    assert history[0]["timestamp"] == history[1]["timestamp"]


async def test_a_file_filed_for_someone_who_stopped_sharing_is_not_shown(database, monkeypatch):
    """A carer's question can file a report under the person they care for,
    and it is that person's from then on. The history chose files by who
    uploaded them, so once the person stopped sharing, `/files/` refused the
    carer the report and the reopened conversation went on signing a link to
    it."""
    from mirobody.agent.chat import message
    from mirobody.server.routers.file_router import _authorize_file_read
    from mirobody.user import care_circle as cc

    signed = AsyncMock(return_value="/files/signed")
    monkeypatch.setattr(message, "regenerate_file_url", signed)
    carer, mom = await _account(database, "carer@example.invalid"), await _account(database, "mom@example.invalid")
    circle = await cc.create_circle(carer)
    await cc.force_accept_managed_member(circle, mom)
    await _asked_with_files(database, "q-mom", ["uploads/mom.jpg", "uploads/mom2.jpg"], user_id=str(carer),
                            subject_id=str(mom))
    await _asked_with_files(database, "q-own", ["uploads/own.jpg"], user_id=str(carer), minute=1)

    async def opened():
        signed.reset_mock()
        history = await message.get_chat_history(str(carer), "s-files")
        shown = [f["file_key"] for m in history if m["messageType"] == "file" for f in m["content_dict"]["files"]]
        assert signed.await_count == len(shown)
        # What was said stays, whatever becomes of the files.
        assert [m["id"] for m in history if m["messageType"] == "text"] == [
            "q-mom", "q-mom-answer", "q-own", "q-own-answer"]
        # One rule for both ways to a file.
        for key in ("uploads/mom.jpg", "uploads/mom2.jpg", "uploads/own.jpg"):
            assert await _authorize_file_read(key, str(carer)) is (key in shown)
        return shown

    everything = ["uploads/mom.jpg", "uploads/mom2.jpg", "uploads/own.jpg"]
    assert await opened() == everything
    assert await cc.set_health_access(mom, circle, cc.ACCESS_NONE)
    assert await opened() == ["uploads/own.jpg"]
    assert await cc.set_health_access(mom, circle, cc.ACCESS_VIEW)
    assert await opened() == everything
    [member] = await database("SELECT id FROM care_circle_members WHERE user_id = :u", {"u": mom}, log_sql=False)
    assert await cc.remove_member(int(member["id"]))
    assert await opened() == ["uploads/own.jpg"]


async def test_a_file_a_1_0_transcript_already_shows_is_not_shown_twice(database, monkeypatch):
    """1.0.x saved an upload as a message of its own."""
    from mirobody.agent.chat import message

    monkeypatch.setattr(message, "regenerate_file_url", AsyncMock(return_value="/files/signed"))
    await _asked_with_files(database, "q-1", ["uploads/a.jpg", "uploads/b.jpg"])
    await message.save_message("1", "1", {"files": [{"file_key": "uploads/a.jpg", "file_name": "a.jpg"}]},
                               "user", "s-files", "web", msg_id="u-1", message_type="file")

    history = await message.get_chat_history("1", "s-files")

    shown = [f["file_key"] for m in history if m["messageType"] == "file" for f in m["content_dict"]["files"]]
    assert sorted(shown) == ["uploads/a.jpg", "uploads/b.jpg"]


async def test_a_shared_conversation_carries_no_document(database, monkeypatch):
    """The link is opened without an account. It shows what was said; the
    photo of a lab report behind it stays with its owner, and so does the
    base64 copy of it that a transcript up to 1.6.6 holds."""
    from mirobody.agent.chat import message, session

    monkeypatch.setattr(message, "regenerate_file_url", AsyncMock(return_value="/files/signed"))
    session_id = await _untitled_session()
    await _asked_with_files(database, "q-1", ["uploads/a.jpg"], session_id=session_id)
    old = [{"type": "tool_result", "tool_call_id": "t", "content": [
        {"type": "image", "base64": "QUJD" * 500, "mime_type": "image/jpeg"}]}, {"type": "text", "text": "read"}]
    await message.save_message("1", "1", old, "assistant", session_id, "web", msg_id="old", question_id="q-1")
    share_id = str(uuid4())
    await database("INSERT INTO th_session_share(share_session_id,session_id,user_id,is_active) "
                   "VALUES (:share,:session,'1',true)", {"share": share_id, "session": session_id}, log_sql=False)

    shared = await session.get_shared_session_history(share_id)

    assert shared["code"] == 0
    assert [m["id"] for m in shared["data"]["history"]] == ["q-1", "q-1-answer", "old"]
    assert "uploads/a.jpg" not in str(shared) and "QUJD" not in str(shared)
    own = await message.get_chat_history("1", session_id)
    assert own[0]["messageType"] == "file"
    assert own[-1]["content_dict"][0]["content"] == [{"type": "image", "mime_type": "image/jpeg", "omitted": True}]
    # Left out on the way to the reader, not taken from the row.
    [row] = await database("SELECT content FROM th_messages WHERE id = 'old'", log_sql=False)
    assert "QUJD" in row["content"]
