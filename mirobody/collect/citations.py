"""The short ids (`r1`, `r2`, ...) a conversation's tool rows carry, kept per
conversation in `th_chat_citation`, keyed like the agent's checkpoint: the
session's owner and id (`agent.checkpointer.thread_for`).

A model cites a row by its rid (`kernel.citations`). The number is minted the
first time a session is shown that row and stored, so it names the same row
after a restart, on any worker, and when the conversation is opened again. A
reading's identity is its observation id; a genotype call's is its upload and
rsID; an aggregate's (a stats line, a day or month bucket) is its definition:
series, window, view and period; a medication plan's is its plan id, a
recorded dose's its event id, and a course's its plan and first day.

Only identities are stored, never a value: `resolve_rids` reads the rows live, so a
reading the person has erased resolves to "gone", not to its old value.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timedelta
from collections.abc import Mapping, Sequence
from typing import Any

from mirobody import standardize
from mirobody.kernel import meds
from mirobody.kernel.series import zone
from mirobody.utils import execute_query
from mirobody.utils.req_ctx import request_language

from .meds.store import PostgresMedicationStore
from .observations import user_tz
from .query import REPORTED_KINDS, _DAY_AUTHORITY_CTE, _FILE_JOIN, _FILE_KEY, _FILE_NAME, _LOCAL_TS, _flag_of, _shown

#: How many of an aggregate's readings `resolve_rids` lists, newest first.
MEMBERS_SHOWN = 50

_MINT = """
WITH input AS (
    SELECT DISTINCT ON (row_key) row_key, detail, ord
      FROM unnest(CAST(:keys AS text[]), CAST(:details AS text[])) WITH ORDINALITY AS t(row_key, detail, ord)
     ORDER BY row_key, ord
),
fresh AS (
    SELECT i.row_key, i.detail, i.ord FROM input i
     WHERE NOT EXISTS (SELECT 1 FROM th_chat_citation c WHERE c.session_id = :sid AND c.row_key = i.row_key)
),
seq AS (
    INSERT INTO th_chat_citation_seq AS s (session_id, n) VALUES (:sid, (SELECT count(*) FROM fresh))
    ON CONFLICT (session_id) DO UPDATE SET n = s.n + EXCLUDED.n
    RETURNING n
),
numbered AS (
    SELECT f.row_key, f.detail,
           'r' || (seq.n - (SELECT count(*) FROM fresh) + ROW_NUMBER() OVER (ORDER BY f.ord)) AS rid
      FROM fresh f, seq
),
inserted AS (
    INSERT INTO th_chat_citation (session_id, rid, row_key, subject_id, detail)
    SELECT :sid, rid, row_key, :subject, CAST(NULLIF(detail, '') AS jsonb) FROM numbered
    ON CONFLICT (session_id, row_key) DO NOTHING
    RETURNING row_key, rid
)
SELECT row_key, rid FROM inserted
UNION ALL
SELECT row_key, rid FROM th_chat_citation WHERE session_id = :sid AND row_key = ANY(CAST(:keys AS text[]))
"""

_KNOWN = "SELECT row_key, rid FROM th_chat_citation WHERE session_id = :sid AND row_key = ANY(CAST(:keys AS text[]))"


def reading_key(observation_id: Any) -> str:
    return f"o:{observation_id}"


def genotype_key(set_id: Any, rsid: str) -> str:
    return f"g:{set_id}:{rsid}"


def medication_key(view: str, row: Mapping[str, Any]) -> str:
    """A `query_medications` row's key, by its view (`kernel.meds`): a plan,
    a recorded dose, or a course of a plan. "" for a row with no identity."""
    if view == "log":
        return f"d:{row['event_id']}" if row.get("event_id") else ""
    if view == "history":
        return f"c:{row['plan_id']}:{row['start']}" if row.get("plan_id") and row.get("start") else ""
    return f"m:{row['plan_id']}" if row.get("plan_id") else ""


def aggregate_key(definition: Mapping[str, Any]) -> str:
    text = json.dumps(dict(definition), sort_keys=True, ensure_ascii=False)
    return "a:" + hashlib.sha1(text.encode()).hexdigest()[:16]


async def mint_rids(session_id: str, subject_id: str, rows: Sequence[tuple[str, Mapping[str, Any] | None]]) -> dict[str, str]:
    """The rid of each `(row_key, aggregate definition or None)`, minting the
    ones this session has not shown yet. Two calls minting at once share no
    number; when they race on the same row, the loser reads the winner's rid."""
    if not rows:
        return {}
    keys = [key for key, _ in rows]
    details = [json.dumps(dict(detail), sort_keys=True, ensure_ascii=False) if detail else "" for _, detail in rows]
    params = {"sid": session_id, "subject": str(subject_id), "keys": keys, "details": details}
    found = {r["row_key"]: r["rid"] for r in (await execute_query(_MINT, params, log_sql=False) or [])}
    missing = [key for key in keys if key not in found]
    if missing:
        rows_back = await execute_query(_KNOWN, {"sid": session_id, "keys": missing}, log_sql=False) or []
        found.update({r["row_key"]: r["rid"] for r in rows_back})
    return found


async def forget_rids(session_id: str) -> None:
    """Drop a conversation's citations, with the conversation."""
    for table in ("th_chat_citation", "th_chat_citation_seq"):
        await execute_query(f"DELETE FROM {table} WHERE session_id = :sid", {"sid": session_id}, log_sql=False)


async def resolve_rids(session_id: str, subject_id: str, rids: Sequence[str]) -> list[dict[str, Any]]:
    """What each rid stands for now, for a caller already authorized to read
    `subject_id`'s record. A rid minted on another record, or never minted,
    resolves to `unknown`; a reading since erased to `gone`."""
    wanted = [rid for rid in dict.fromkeys(rids) if isinstance(rid, str)]
    if not wanted:
        return []
    stored = await execute_query(
        "SELECT rid, row_key, subject_id, detail FROM th_chat_citation WHERE session_id = :sid AND rid = ANY(:rids)",
        {"sid": session_id, "rids": wanted}, log_sql=False) or []
    by_rid = {r["rid"]: r for r in stored if str(r["subject_id"]) == str(subject_id)}
    readings = await _readings(subject_id, [r["row_key"][2:] for r in by_rid.values() if r["row_key"].startswith("o:")])
    calls = await _genotypes(subject_id, [r["row_key"] for r in by_rid.values() if r["row_key"].startswith("g:")])
    medications = await _medications(subject_id, [r["row_key"] for r in by_rid.values()
                                                  if r["row_key"].startswith(_MEDICATION_KEYS)])
    out = []
    for rid in wanted:
        row = by_rid.get(rid)
        if row is None:
            out.append({"rid": rid, "status": "unknown"})
        elif row["row_key"].startswith(("o:", "g:")):
            found = readings.get(row["row_key"][2:]) if row["row_key"].startswith("o:") else calls.get(row["row_key"])
            kind = "reading" if row["row_key"].startswith("o:") else "genotype"
            out.append({"rid": rid, "status": "ok", "kind": kind, **found} if found
                       else {"rid": rid, "status": "gone"})
        elif row["row_key"].startswith(_MEDICATION_KEYS):
            # Before this branch a medication's key fell to the aggregate one
            # below and resolved "ok" over no readings at all.
            found = medications.get(row["row_key"])
            out.append({"rid": rid, "status": "ok", "kind": "medication", **found} if found
                       else {"rid": rid, "status": "gone"})
        else:
            detail = row["detail"] if isinstance(row["detail"], dict) else json.loads(row["detail"] or "{}")
            members = await _members(subject_id, detail)
            # The stored detail names the series as it was at mint time, in English;
            # its members are one series, so the first one's `label` names it in the
            # reader's language (#231).
            label = next((m["label"] for m in members["readings"][:1] if m.get("label")), None)
            out.append({"rid": rid, "status": "ok", "kind": "aggregate", **detail, **members,
                        **({"label": label} if label else {})})
    return out


#: `value_num`, `comparator`, `ref_low` and `ref_high` are read only to
#: compute `flag` (`_flag_of`, the same function `collect/query.py` uses for
#: every other view); `_public` drops them before a row reaches a client.
_READING_COLUMNS = f"""o.id, o.display AS indicator, o.code_system AS system, o.code, o.name_text AS name,
       o.value_text AS value,
       o.unit_text AS unit, o.ref_text AS ref, o.flag_text, o.value_num, o.comparator, o.ref_low, o.ref_high,
       o.kind AS record_kind, o.modality, o.source_kind,
       to_char({_LOCAL_TS}, 'YYYY-MM-DD HH24:MI:SS') AS time, {_FILE_KEY} AS file_key, {_FILE_NAME}"""


async def _readings(subject_id: str, ids: Sequence[str]) -> dict[str, dict[str, Any]]:
    numeric = [int(i) for i in ids if str(i).isdigit()]
    if not numeric:
        return {}
    rows = await execute_query(
        f"SELECT {_READING_COLUMNS} FROM v_observation o {_FILE_JOIN} WHERE o.user_id = :uid AND o.id = ANY(:ids)",
        {"uid": str(subject_id), "ids": numeric}, log_sql=False) or []
    return {str(r["id"]): _public(r) for r in rows}


async def _genotypes(subject_id: str, keys: Sequence[str]) -> dict[str, dict[str, Any]]:
    """Genotype calls by citation key, read live: a call in an upload since
    replaced or deleted is gone. Shaped like a reading, so a client shows it
    with the reading's view (name, value, day, source file)."""
    parts = [key.split(":", 2) for key in keys]
    wanted = [p for p in parts if len(p) == 3 and p[0] == "g" and p[1].isdigit() and p[2]]
    if not wanted:
        return {}
    rows = await execute_query(
        """SELECT s.id AS set_id, g.rsid, g.gene, g.genotype_raw, s.file_key, decrypt_content(f.file_name) AS file_name,
                  to_char(COALESCE(s.activated_at, s.created_at), 'YYYY-MM-DD HH24:MI:SS') AS time
             FROM th_genotype g
             JOIN th_genotype_set s ON s.id = g.set_id
             LEFT JOIN th_files f ON f.file_key = s.file_key
            WHERE s.user_id = :uid AND s.status = 'active'
              AND (g.set_id, g.rsid) IN (SELECT * FROM unnest(CAST(:sets AS bigint[]), CAST(:rsids AS text[])))""",
        {"uid": str(subject_id), "sets": [int(s) for _, s, _ in wanted], "rsids": [r for _, _, r in wanted]},
        log_sql=False) or []
    return {
        genotype_key(r["set_id"], r["rsid"]): {
            "name": f"{r['gene']} {r['rsid']}" if r["gene"] else r["rsid"], "indicator": r["rsid"],
            "value": r["genotype_raw"], "unit": "", "time": r["time"] or "",
            "source_kind": "file" if r["file_key"] else "", "file_key": r["file_key"] or "",
            "file": r["file_name"] or "", "record_kind": "measurement",
        }
        for r in rows
    }


_MEDICATION_KEYS = ("m:", "d:", "c:")


async def _medications(subject_id: str, keys: Sequence[str]) -> dict[str, dict[str, Any]]:
    """Medication rows by citation key, read live: a plan, a dose or a course
    since deleted is gone. The name is stored encrypted, as everywhere. A
    plan's or dose's own status is `state`: `status` is the resolution's. A plan's key is its id; a dose's, its event's; a
    course's, its plan's and first day's (`medication_key`)."""
    if not keys:
        return {}
    uid = str(subject_id)
    plan_ids = [k[2:] for k in keys if k.startswith("m:")]
    event_ids = [k[2:] for k in keys if k.startswith("d:")]
    courses = [k[2:].rsplit(":", 1) for k in keys if k.startswith("c:") and k.count(":") >= 2]
    out: dict[str, dict[str, Any]] = {}
    if plan_ids:
        for r in await execute_query(
                "SELECT plan_id, decrypt_content(concept_text) AS concept_text, status, to_char(start_date, 'YYYY-MM-DD') AS since,"
                " to_char(end_date, 'YYYY-MM-DD') AS until FROM th_medication_plan"
                " WHERE user_id = :uid AND deleted = 0 AND plan_id = ANY(:ids)",
                {"uid": uid, "ids": plan_ids}, log_sql=False) or []:
            out[f"m:{r['plan_id']}"] = {"view": "plan", "plan_id": r["plan_id"], "medication": r["concept_text"],
                                        "state": r["status"], "since": r["since"] or "", "until": r["until"] or ""}
    if event_ids:
        for r in await execute_query(
                "SELECT e.event_id, e.plan_id, e.status, to_char(e.local_date, 'YYYY-MM-DD') AS date,"
                " decrypt_content(p.concept_text) AS concept_text"
                " FROM th_dose_event e LEFT JOIN th_medication_plan p ON p.plan_id = e.plan_id"
                " WHERE e.user_id = :uid AND e.deleted = 0 AND e.event_id = ANY(:ids)",
                {"uid": uid, "ids": event_ids}, log_sql=False) or []:
            out[f"d:{r['event_id']}"] = {"view": "log", "plan_id": r["plan_id"], "medication": r["concept_text"] or "",
                                         "state": r["status"], "date": r["date"]}
    if courses:
        rows = await execute_query(
                "SELECT c.plan_id, c.order_id, c.start_date, c.end_date, c.closed_by FROM th_medication_course c"
                " JOIN th_medication_plan p ON p.plan_id = c.plan_id AND p.deleted = 0"
                " WHERE c.user_id = :uid AND (c.plan_id, c.start_date)"
                " IN (SELECT * FROM unnest(CAST(:plans AS text[]), CAST(:starts AS date[])))",
                {"uid": uid, "plans": [p for p, _ in courses], "starts": [s for _, s in courses]}, log_sql=False) or []
        if rows:
            # Settled by the rule the history view used, so the course a
            # citation opens ends where the answer said it did.
            store = PostgresMedicationStore()
            plans = {pid: await store.get(pid) for pid in {str(r["plan_id"]) for r in rows}}
            today = datetime.now().astimezone(zone(await user_tz(uid))).date()
            for r in rows:
                plan = plans.get(str(r["plan_id"]))
                if plan is None:
                    continue
                stored = meds.Course(str(r["plan_id"]), str(r["order_id"] or ""), r["start_date"], r["end_date"],
                                     r["closed_by"])
                course = meds.settle_courses(plan, (stored,), today=today)[0]
                out[f"c:{course.plan_id}:{course.start.isoformat()}"] = {
                    "view": "history", "plan_id": course.plan_id, "medication": plan.concept.text,
                    "start": course.start.isoformat(), "end": course.end.isoformat() if course.end else "",
                    "closed_by": course.closed_by or ""}
    return out


async def _members(subject_id: str, detail: Mapping[str, Any]) -> dict[str, Any]:
    """The readings an aggregate was computed over: how many, the first and
    last day, and the newest `MEMBERS_SHOWN` of them."""
    series = detail.get("series")
    if not series:
        return {"total": 0, "readings": []}
    params: dict[str, Any] = {"uid": str(subject_id), "series": series, "limit": MEMBERS_SHOWN}
    where = ""
    if detail.get("from_time") and detail.get("to_time"):
        params.update(lo=detail["from_time"], hi=detail["to_time"])
        where = f" AND to_char({_LOCAL_TS}, 'YYYY-MM-DD HH24:MI') >= :lo AND to_char({_LOCAL_TS}, 'YYYY-MM-DD HH24:MI') < :hi"
    else:
        if detail.get("from"):
            params["lo"], where = detail["from"], where + " AND o.local_date >= CAST(:lo AS date)"
        if detail.get("to"):
            params["hi"], where = detail["to"], where + " AND o.local_date <= CAST(:hi AS date)"
    cte, members = "", ""
    if detail.get("view") == "trend" and detail.get("basis") == "day_authority":
        params.update(names=[series], reported=REPORTED_KINDS)
        cte = _DAY_AUTHORITY_CTE.format(where=where)
        members = " JOIN base ON base.id = o.id"
    rows = await execute_query(
        f"""{cte}
            SELECT {_READING_COLUMNS}, COUNT(*) OVER () AS total,
                   to_char(MIN(o.local_date) OVER (), 'YYYY-MM-DD') AS first_day,
                   to_char(MAX(o.local_date) OVER (), 'YYYY-MM-DD') AS last_day
              FROM v_observation o {members} {_FILE_JOIN}
             WHERE o.user_id = :uid AND o.series_id = :series {where}
             ORDER BY o.observed_start DESC, o.id DESC LIMIT :limit""",
        params, log_sql=False) or []
    if not rows:
        return {"total": 0, "readings": []}
    head = rows[0]
    readings = [_public({k: v for k, v in r.items() if k not in ("total", "first_day", "last_day")}) for r in rows]
    return {"total": int(head["total"]), "first_day": head["first_day"], "last_day": head["last_day"],
            "readings": readings}


#: The length of a sub-day bucket, by view.
_SUBDAY = {"minute": timedelta(minutes=1), "hour": timedelta(hours=1)}


def aggregate_definition(method: str, view: str, row: Mapping[str, Any], start: str = "", end: str = "") -> dict[str, Any]:
    """What an aggregate row was computed over: its series and the local days
    (or, below a day, the local minutes) it covers. `start`/`end` are the
    query window's local dates, inclusive; a bucket narrows them to its period."""
    detail: dict[str, Any] = {"view": view if method == "buckets" else "stats", "series": row.get("series") or "",
                              "indicator": row.get("indicator") or ""}
    if method == "trend":
        return {**detail, "view": "trend", "basis": "day_authority",
                "from": row.get("first_date") or "", "to": row.get("last_date") or ""}
    period = str(row.get("period") or "")
    if method != "buckets" or not period:
        return {**detail, "from": start, "to": end}
    detail["period"] = period
    if view in _SUBDAY:
        first = datetime.strptime(period, "%Y-%m-%d %H:%M")
        return {**detail, "from_time": period, "to_time": (first + _SUBDAY[view]).strftime("%Y-%m-%d %H:%M")}
    first = date.fromisoformat(period[:10])
    if view == "week":
        last = first + timedelta(days=6)
    elif view == "month":
        last = (first.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)
    else:
        last = first
    return {**detail, "from": first.isoformat(), "to": last.isoformat()}


#: Columns read only to compute `flag`, never shown to a client.
_FLAG_INPUTS = ("flag_text", "value_num", "comparator", "ref_low", "ref_high")


def _public(row: Mapping[str, Any]) -> dict[str, Any]:
    flag = _flag_of(row)
    out = {k: ("" if v is None else v) for k, v in row.items() if k != "id" and k not in _FLAG_INPUTS}
    out["flag"] = flag
    out["value"] = _shown(out.get("value"), out.get("unit"))
    out["file"] = out.pop("file_name", "") or ""
    # The same name the indicator list shows (#231): a cite on a device reading or
    # a statistic otherwise named it by LOINC's long name.
    if out.get("system") == standardize.LOINC_SYSTEM and out.get("code"):
        names = standardize.names_for(out["code"], request_language())
        if names is not None and names.display:
            out["label"] = names.display
    return out


__all__ = ["MEMBERS_SHOWN", "aggregate_definition", "aggregate_key", "forget_rids", "genotype_key", "medication_key",
           "mint_rids", "reading_key", "resolve_rids"]
