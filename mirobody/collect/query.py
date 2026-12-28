"""The read side of the observation model: one read authority, in SQL.

It lives beside `observations.py`, the one WRITER of the same tables,
because the tables are what the two share: a reader that guesses where a day
begins while the writer stores one is the whole class of bug this pair
exists to prevent. The agent layer holds the TOOL
(`agent/tools/health_indicators_service.py`) and this is the implementation
it is handed.

Every surface that shows a person their own readings goes through this
class: the chat agent's tool, an MCP client, the web client's Indicators
tab, a daily summary. Every query reads `v_observation`, which already hides
amended and retracted rows and carries the coding, and nothing else: no
reader re-derives a day, a unit or an identity.

## What an "indicator" is now

The unit of comparison is the SERIES (`standardize.series`): every cholesterol
reading of this person, in mg/dL or mmol/L, from a file or typed in, is one
series with one `series_id`. The catalogue lists series; a selection by
`indicators` accepts a series id, a LOINC code, the series' display name or
a name as printed on a report, so a model can copy any of them back.

## Units

A series may hold readings printed in two units (5.6 mmol/L and 100 mg/dL
are one series), and every view answers it in ONE, decided per reader, not
per person (#390). A coded series is read in its display unit
(`standardize.display_unit`): its reference unit, which the vocabulary fixes
(the first example unit of its most commonly ordered member code), as the
reader's language reads it (`unit_profile`: glucose in mg/dL for `en`, in
mmol/L for `zh-CN`; an MCP client gets the reference unit). Before 1.6.4 it
was the unit this person's reports printed most often, the newest on a tie,
so one more reading could turn a whole history into the other unit and two
people saw one indicator in two units. An uncoded series is still read that
way (`units.pick_display_unit`), and so is a coded one whose display unit
none of this person's readings convert to (an analyte whose molar mass is
not carried), rather than leave all of them out of every statistic.

A reading printed in another unit is converted from its printed number with
today's unit rules (`SeriesUnit.ratios`, `units.convert_value` with the
reading's own code) and written with the figures it printed (`_figures`:
69.2 kg is 153 lb), the same arithmetic and rounding in SQL (`_VALUE_STD`) as
for a raw row (`_in_series_unit`), so a reading is one number in every view
and a statistic is over the numbers a page shows; its range is converted
with it. The stored canonical pair is not read here. The unit
is labelled with the person's newest printed spelling of it when they have
readings in it (`bpm`, not `/min`), else `standardize.unit_label`. A raw row
keeps what the report printed in `printed`, for the places that show a
source; the model's columns never carry it. A reading whose unit does not
convert (albumin in g/L and umol/L, with no molar mass) keeps its own unit,
is marked `unit_differs`, and is left out of every statistic.

A series read by frequency whose chosen unit is a device decoder's storage
convenience (`ms`, `s`, `J`, written only by device rows) answers in the
first unit of the same dimension its LOINC code declares (`93832-4` declares
`h`), or, with no LOINC at all (`kernel/metrics.py`'s `Metric.canonical`
filed it under its catalogue NAME, `mirobody-device:<name>`), in the one
`standardize.device_reading_units` names for it (#297); every other uncoded
series, an epoch included (`sleepEndTime`), keeps its storage unit.

Before this, the web chart plotted 212 mg/dL and 4.90 mmol/L of one
cholesterol as a fall from 212 to 4.9, and a stats row answered in mol/L,
which a small model read as "these cannot be compared" (#271).

## Election

For `view=day` and coarser, the answer is the day's published authority:
the observation `th_day_authority` names for that (series, local day), or the
newest reading of the day where nothing has been elected, and `provenance`
says which. Election happens once, on the write side
(`standardize/aggregate/election.py`), which is what keeps the chat answer and
the dashboard identical by construction rather than by two implementations
agreeing.
"""

from __future__ import annotations

import logging
import math
import re
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Context, Decimal
from fractions import Fraction
from typing import Any, NamedTuple

from mirobody import standardize
from mirobody.kernel import metrics, query, units
from mirobody.kernel.coerce import number
from mirobody.kernel.local_day import zone_for
from mirobody.kernel.ops import is_driver_exception
from mirobody.kernel.tools import PROVENANCE_REPORTED
from mirobody.collect.observations import (
    CHECK_VERBATIM,
    GRAIN_DAY,
    GRAIN_WINDOW,
    KIND_CONDITION,
    KIND_MEASUREMENT,
    KIND_NOTE,
    KIND_SYMPTOM,
    MODALITY_DEVICE,
    MODALITY_UNVERIFIED,
    contains_pattern,
    user_tz,
)
from mirobody.kernel.infra import execute_query
from mirobody.kernel.req_ctx import get_req_ctx, request_language

logger = logging.getLogger(__name__)

#: Names listed for the MODEL: a token budget. The browser gets `REST_CATALOG_MAX`.
CATALOG_MAX = 200
REST_CATALOG_MAX = 2000
#: Raw rows per indicator for the browser's reading list, the 200 the web
#: client pages through. The model gets `query.ROW_CAP`.
REST_ROW_MAX = 200

#: How many series one keyword search may expand to.
MAX_KEYWORD_NAMES = 12

_SUBDAY_TRUNC = {"minute": "minute", "hour": "hour"}
_DAY_TRUNC = {"day": "day", "week": "week", "month": "month"}

#: The local wall clock of a row. `tz` is an IANA name or `UTC±HH:MM`;
#: Postgres reads a bare `UTC+8` with the POSIX sign (west positive), so an
#: offset is applied as an interval instead of handed to AT TIME ZONE.
_LOCAL_TS = (
    "CASE WHEN o.tz ~ '^UTC[+-]' THEN (o.observed_start AT TIME ZONE 'UTC') + (substr(o.tz, 4))::interval"
    " ELSE o.observed_start AT TIME ZONE o.tz END"
)

# Whole-second formatting collapsed distinct device samples onto one displayed
# instant. Keep PostgreSQL's microseconds without padding whole-second rows.
# A day figure (`grain='day'`, a device's daily minimum or total) is a
# statistic of the day stored at local midnight, so it shows its date alone:
# shown "2026-11-18 00:00:00", a local model answered that the day's lowest
# heart rate fell at midnight (1.6.2 release test).
_LOCAL_TIME = (
    f"CASE WHEN o.grain = '{GRAIN_DAY}' THEN to_char({_LOCAL_TS}, 'YYYY-MM-DD')"
    f" ELSE rtrim(rtrim(to_char({_LOCAL_TS}, 'YYYY-MM-DD HH24:MI:SS.US'), '0'), '.') END"
)

#: The first number a reading printed, and the significant figures `_like`
#: writes it with once converted (`_figures`, the same rule): three at least;
#: for a decoder's storage number (`sr.stored`) its zeros are scale, not
#: precision, and it shows at most `query.SHOWN_DIGITS`.
_PRINTED_NUMBER = r"substring(o.value_text from '\d+(?:\.\d+)?')"
_STORED_NUMBER = rf"regexp_replace({_PRINTED_NUMBER}, '\.0$', '')"
_PRINTED_FIGURES = (
    f"CASE WHEN sr.stored THEN LEAST({query.SHOWN_DIGITS}, GREATEST(3, length("
    f"CASE WHEN strpos({_STORED_NUMBER}, '.') > 0 THEN ltrim(replace({_STORED_NUMBER}, '.', ''), '0')"
    f" ELSE btrim({_STORED_NUMBER}, '0') END)))"
    f" ELSE GREATEST(3, length(ltrim(replace({_PRINTED_NUMBER}, '.', ''), '0'))) END"
)

#: Each series' unit (`SeriesUnit`), joined to its readings: the series' unit
#: by series, and, by (series, printed unit), the line that takes a number in
#: that unit to it (`SeriesUnit.ratios`), from `_unit_params`. One statement
#: reads every series in its own unit.
_SERIES_UNIT_JOIN = (
    " LEFT JOIN unnest(CAST(:su_ids AS text[]), CAST(:su_ucum AS text[]))"
    " AS su(series_id, ucum) ON su.series_id = o.series_id"
    " LEFT JOIN unnest(CAST(:sr_ids AS text[]), CAST(:sr_unit AS text[]), CAST(:sr_num AS numeric[]),"
    " CAST(:sr_den AS numeric[]), CAST(:sr_plus AS numeric[]), CAST(:sr_stored AS boolean[]))"
    " AS sr(series_id, unit, num, den, plus, stored) ON sr.series_id = o.series_id AND sr.unit = o.unit_ucum"
)

#: A reading's number in its series' unit, which every statistic reads: as
#: printed in that unit, else its printed number through its unit's line,
#: written with the figures it printed (the number `_in_series_unit` shows),
#: else NULL, which no statistic counts. 69.2 kg read in lb was 153 in a raw
#: row and 152.56 as the mean of its day, its only reading (#390). The line is
#: an exact fraction in `numeric` (25,200,000 ms is 7 h, not 6.999999999999999),
#: and `round(numeric)` rounds a half away from zero, as `_rounded` does. Each
#: CASE branch spells it out, so it runs only for a converted reading.
_CONVERTED = "(o.value_num * sr.num / sr.den + sr.plus)"
_VALUE_STD = (
    "CASE WHEN o.value_num IS NULL THEN NULL"
    " WHEN su.ucum IS NULL OR COALESCE(o.unit_ucum, '') IN ('', su.ucum) THEN o.value_num::double precision"
    " WHEN sr.num IS NULL THEN NULL"
    f" WHEN {_CONVERTED} = 0 THEN 0::double precision"
    f" ELSE round({_CONVERTED}, CAST(LEAST(12, GREATEST(0,"
    f" {_PRINTED_FIGURES} - 1 - floor(log(abs({_CONVERTED}))))) AS int))::double precision"
    " END AS value_std"
)

#: A count over the readings inside `:vmin`..`:vmax`, either end open, in the
#: series' unit, which is the unit the row reports. NULL when no band was
#: asked for. Compared on printed values, 80 umol/L counted and 0.9 mg/dL did
#: not, the same creatinine.
_STAT_BAND = (
    "CASE WHEN CAST(:vmin AS DOUBLE PRECISION) IS NULL AND CAST(:vmax AS DOUBLE PRECISION) IS NULL THEN NULL"
    " ELSE {agg} FILTER (WHERE value_std IS NOT NULL"
    " AND (CAST(:vmin AS DOUBLE PRECISION) IS NULL OR value_std >= CAST(:vmin AS DOUBLE PRECISION))"
    " AND (CAST(:vmax AS DOUBLE PRECISION) IS NULL OR value_std <= CAST(:vmax AS DOUBLE PRECISION))) END"
)

#: Spread and centre, over `value_std` like every other statistic.
_STAT_MEDIAN = "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY value_std)"
_STAT_STDDEV = "STDDEV_SAMP(value_std)"

#: Whether `_flag_of` gives a row a flag, in SQL, branch for branch: the
#: stored value against its own stored range where both are numbers, else the
#: flag that was printed. SQL, because a raw answer keeps `query.ROW_CAP` rows
#: per series: filtered after that cut, a series whose newest 50 readings are
#: in range answered that it had never been out of it. One set of rows runs
#: through both rules in `test_postgres_regressions.py`.
_FLAGGED = (
    "(CASE WHEN o.value_num IS NULL OR o.comparator <> '' OR (o.ref_low IS NULL AND o.ref_high IS NULL)"
    " THEN o.flag_text <> ''"
    " ELSE COALESCE(o.value_num > o.ref_high, false) OR COALESCE(o.value_num < o.ref_low, false) END)"
)

# Propagate the evidence status of the rows actually used by each result:
# an out-of-window or unelected reading must not taint an unrelated answer.
_UNVERIFIED_ROW = f"o.modality = '{MODALITY_UNVERIFIED}' AS unverified"

#: What a person reports about themselves: a symptom felt, a diagnosis given,
#: or a note on their day, in their own words, with no value and no unit. The
#: same table as a reading, so the model's tool reads both, and each row says
#: which it is (`provenance="reported"`). The web client's Indicators tab lists
#: readings only (`reported=False`); the journal is its own tab there.
REPORTED_KINDS = [KIND_SYMPTOM, KIND_CONDITION, KIND_NOTE]

#: What a reported row carries beyond a reading's columns: its kind, why it
#: is uncoded, and the note the person added (encrypted at rest).
_REPORTED_COLUMNS = (
    "o.kind = ANY(:reported) AS reported, o.kind, o.reason,"
    " CASE WHEN o.kind = ANY(:reported) THEN decrypt_content(o.note_text) END AS note"
)

_FILE_KEY = "CASE WHEN o.source_kind = 'file' THEN substr(o.source_ref, 10) END"

#: The document a reading came from, by NAME. Handed only the key, the model
#: cited "web_uploads/17eaf4f6-…-edbee3267ea6.pdf" as the source of a value.
#: `file_name` is encrypted; the key may carry a legacy `_#_<page>` suffix.
_FILE_JOIN = """LEFT JOIN th_files f
                         ON o.source_kind = 'file'
                        AND f.file_key = split_part(substr(o.source_ref, 10), '_#_', 1)"""
_FILE_NAME = "decrypt_content(f.file_name) AS file_name"
#: A finding's word-for-word check against its document (`CHECK_VERBATIM`):
#: `pass`, `fail`, or NULL when nothing was checked (a measurement, a row
#: with no document text, a finding written before 1.6.4).
_VERBATIM_JOIN = f"LEFT JOIN th_check_result cv ON cv.observation_id = o.id AND cv.rule = '{CHECK_VERBATIM}'"
_VERBATIM = "cv.verdict AS verbatim"

def _periods_cte(anchor: str) -> str:
    """`chain`, `cut` and `visible_periods`: when each anchored visible entry
    began its current period. `anchor` is the FROM/WHERE naming the visible
    rows (`v`) to start from; the caller writes `WITH RECURSIVE`.

    `v_observation` shows only the end of an amendment chain, so this walks the
    chain back through `amends`. A correction keeps its entry's period; a
    retraction ends one, and the row that reasserts the entry after it starts
    the next. So the period starts at the oldest row newer than the latest
    retraction in the chain, or at the chain's first row when nothing was ever
    retracted. Taking the visible row's own time instead listed an old reading
    corrected yesterday as new; taking the root's missed a reassertion; and
    taking the visible row whenever any retraction was present made a reading
    corrected after its reassertion look newer than it is.

    The walk's step reads `th_observation`, not the view: the rows behind a
    visible one (retracted, amended) are exactly what the view hides. Every
    anchor and every reader of the result reads the view.

    The anchor must narrow the walk itself. A recursive CTE is an optimisation
    fence, so the outer query's filters never reach inside it: unanchored, it
    walked every visible row in the database on each page (0.69 s against
    0.22 s at 62k rows, 21k of them the reader's). Two anchors are exact:
    one page's ids, and rows written after a cutoff, because a period never
    starts after its visible row was written.
    """
    return f"""
chain AS (
    SELECT v.id AS visible_id, v.id AS chain_id, v.amends, v.status, v.created_at, 0 AS depth
      {anchor}
    UNION ALL
    SELECT p.visible_id, o.id, o.amends, o.status, o.created_at, p.depth + 1
      FROM chain p
      JOIN th_observation o ON o.id = p.amends
), cut AS (
    SELECT visible_id, MIN(depth) FILTER (WHERE status = 'entered-in-error') AS depth
      FROM chain
     GROUP BY visible_id
), visible_periods AS (
    SELECT c.visible_id, MIN(c.created_at) AS period_start
      FROM chain c
      JOIN cut ON cut.visible_id = c.visible_id
     WHERE cut.depth IS NULL OR c.depth < cut.depth
     GROUP BY c.visible_id
)
"""


#: Visible rows of `:uid` written after `:since`: the only rows whose period
#: can start after it.
_WRITTEN_SINCE = "FROM v_observation v WHERE v.user_id = :uid AND v.created_at > :since"

#: What the web's records table may ask for in one page.
RECORDS_PAGE_MAX = 200

#: The columns an export of records carries, in order. A whitelist, not
#: "whatever the row has": a field added to the row later does not leave in a
#: download until it is named here.
RECORD_EXPORT_COLUMNS = (
    "row_id", "kind", "indicator", "name", "code", "system", "series", "time", "date",
    "value", "unit", "ref", "flag", "printed_value", "printed_unit", "printed_ref", "value_canonical",
    "unit_canonical", "modality", "source_kind", "file", "file_key", "created_at", "provenance", "text",
    "verbatim",
)


def export_row(row: dict) -> dict:
    """One records row as `RECORD_EXPORT_COLUMNS`: the reading in its series'
    unit, and beside it what the report printed, flattened for a CSV."""
    printed = row.get("printed") or {}
    flat = {**row, "printed_value": printed.get("value", ""), "printed_unit": printed.get("unit", ""),
            "printed_ref": printed.get("ref", "")}
    return {k: flat.get(k) for k in RECORD_EXPORT_COLUMNS}


#: A reading's place in time: `MAX` is the newest of a group, `MIN` the
#: oldest, the id deciding a tie; element 2 is the row to fetch. An
#: `ARRAY_AGG(x ORDER BY ...)` sorts the whole group for that row (280 ms
#: against 110 to name the unit of 186,000 heart rates, 2026-12-28). Fetch
#: with `id = ANY(ARRAY(SELECT ...))`, never a join: the planner guesses
#: thousands of groups and JIT-compiles the join (800 ms).
_IN_TIME = "ARRAY[(DATE_PART('epoch', o.observed_start) * 1000000)::bigint, o.id]"

#: The identity a group reports: that of its most recent row, so a series
#: holding two codes (mass and molar cholesterol) names one consistent pair.
#: The name falls back to the printed one, as the catalogue's does: `display`
#: is the LOINC catalogue's, which a device series and an uncoded `local:`
#: reading lack, so their aggregate rows came back nameless (22 of 29 series
#: in one evaluation database, 2026-11-09). Each `base` selects `name_text`.
_LATEST_IDENTITY = (
    "COALESCE((ARRAY_AGG(display ORDER BY at DESC))[1],"
    " (ARRAY_AGG(name_text ORDER BY at DESC))[1]) AS display,"
    " (ARRAY_AGG(code_system ORDER BY at DESC))[1] AS code_system,"
    " (ARRAY_AGG(code ORDER BY at DESC))[1] AS code"
)


def _with_generated_codes(names: list[str]) -> list[str]:
    """`names`, with the LOINC code a generated `daily{Total,Sum}{Indicator}`
    name now carries appended for every one that has switched
    (`observations.catalog_alias`, #333): `dailyTotalSteps` is still asked
    for by that name, but the row is filed under `steps`' own code (55423-8)
    now. Any other name passes through unchanged."""
    out = list(names)
    for name in names:
        found = metrics.daily_aggregate_metric(name)
        if found is None or found[1] not in ("total", "sum"):
            continue
        system, code = found[0].canonical
        if system == metrics.SYSTEM_LOINC:
            out.append(code)
    return out


def unit_profile() -> str:
    """The display profile this request reads units in
    (`standardize.unit_profile`): the context's `unit_profile` when a surface
    set one (MCP sets the reference unit), else the request language's."""
    return get_req_ctx("unit_profile") or standardize.unit_profile(request_language())


class PostgresHealthQuery:
    """`query.HealthQuery` over `v_observation`.

    Async: the port is declared with plain `def` so an in-memory implementation
    stays possible, and `HealthIndicatorsService` awaits whatever it gets back.

    `reported=False` leaves out what the person reported. The kind filter sits
    where a series is FOUND (the catalogue, `_by_names`, `_labels`,
    `_with_a_flag`), so no later statement can receive one.
    """

    def __init__(self, *, reported: bool = True) -> None:
        self._reported = reported

    async def records(
        self,
        subject_id: str,
        *,
        kind: str = KIND_MEASUREMENT,
        modalities: list[str] | None = None,
        start_time: date | None = None,
        end_time: date | None = None,
        created_since: datetime | None = None,
        keywords: str | None = None,
        limit: int | None = 50,
        offset: int = 0,
        notes: bool = False,
    ) -> dict[str, Any]:
        """Visible entries across every series, newest observed first, one page.

        `created_since` compares the start of each entry's current period
        (`_periods_cte`), the same instant `delta` counts, so the rows
        behind a "3 new" badge are exactly these. `start_time` / `end_time` are
        days observed, inclusive. `keywords` is matched literally against the
        printed and the display name. `limit=None` is every row, for an export.
        `notes=True` adds each row's decrypted note as `comment`, a reading's
        too; without it only a reported entry's note is decrypted.
        """
        params: dict[str, Any] = {
            "uid": str(subject_id),
            "offset": max(0, int(offset)),
            "kind": kind,
            "modalities": modalities or [],
            "reported": REPORTED_KINDS,
        }
        conditions = ["o.user_id = :uid", "(:kind = 'all' OR o.kind = :kind)"]
        if modalities:
            conditions.append("o.modality = ANY(:modalities)")
        if start_time is not None:
            params["start_time"] = start_time
            conditions.append("o.local_date >= :start_time")
        if end_time is not None:
            params["end_time"] = end_time
            conditions.append("o.local_date <= :end_time")
        if keywords and keywords.strip():
            params["keywords"] = contains_pattern(keywords.strip())
            conditions.append("(o.name_text ILIKE :keywords OR COALESCE(o.display, '') ILIKE :keywords)")
        if not self._reported:
            conditions.append("o.kind <> ALL(:reported)")
        page = ""
        if limit is not None:
            params["limit"] = max(1, int(limit))
            page = "LIMIT :limit OFFSET :offset"
        elif params["offset"]:
            page = "OFFSET :offset"
        comment = ", decrypt_content(o.note_text) AS comment" if notes else ""
        columns = f"""o.id, o.series_id, o.display, o.name_text, o.value_text, o.unit_text,
                   o.ref_text, o.ref_low, o.ref_high, o.flag_text, o.value_num, o.comparator, o.unit_ucum,
                   o.value_canonical, o.unit_canonical,
                   {_LOCAL_TIME} AS local_time,
                   o.observed_start, o.observed_end,
                   o.local_date, o.modality, o.code_system, o.code, o.elected, o.outcome,
                   o.source_kind, p.period_start,
                   {_REPORTED_COLUMNS},
                   {_FILE_KEY} AS file_key, {_FILE_NAME}, {_VERBATIM}{comment}"""
        where = " AND ".join(conditions)
        if created_since is None:
            # Browsing: the page first, then the chains of its rows only.
            sql = f"""
            WITH RECURSIVE page AS (
                SELECT o.id, COUNT(*) OVER () AS total
                  FROM v_observation o
                 WHERE {where}
                 ORDER BY o.observed_start DESC, o.id DESC
                 {page}
            ), {_periods_cte("FROM v_observation v JOIN page ON page.id = v.id")}
            SELECT {columns}, page.total
              FROM page
              JOIN v_observation o ON o.id = page.id
              JOIN visible_periods p ON p.visible_id = o.id
            {_FILE_JOIN} {_VERBATIM_JOIN}
             ORDER BY o.observed_start DESC, o.id DESC
            """
        else:
            params["since"] = created_since
            sql = f"""
            WITH RECURSIVE {_periods_cte(_WRITTEN_SINCE)}
            SELECT {columns}, COUNT(*) OVER () AS total
              FROM v_observation o
              JOIN visible_periods p ON p.visible_id = o.id
            {_FILE_JOIN} {_VERBATIM_JOIN}
             WHERE {where} AND p.period_start > :since
             ORDER BY o.observed_start DESC, o.id DESC
             {page}
            """
        rows = await execute_query(sql, params, log_sql=False) or []
        total = int(rows[0]["total"]) if rows else 0
        if not rows and params["offset"]:
            # Past the end: the window count went with the rows, so ask once.
            total = await self._records_total(where, params, since=created_since is not None)
        unit_of = await self.series_units(subject_id, [r["series_id"] for r in rows])
        return {
            "rows": [_record_row(r, unit_of.get(r["series_id"])) for r in rows],
            "total": total,
            "has_more": params["offset"] + len(rows) < total,
        }

    async def _records_total(self, where: str, params: dict[str, Any], *, since: bool) -> int:
        if since:
            sql = f"""
            WITH RECURSIVE {_periods_cte(_WRITTEN_SINCE)}
            SELECT COUNT(*) AS total
              FROM v_observation o
              JOIN visible_periods p ON p.visible_id = o.id
             WHERE {where} AND p.period_start > :since
            """
        else:
            sql = f"SELECT COUNT(*) AS total FROM v_observation o WHERE {where}"
        rows = await execute_query(sql, params, log_sql=False) or []
        return int(rows[0]["total"]) if rows else 0

    async def delta(
        self,
        subject_id: str,
        since: datetime,
        *,
        target_kind: str = "all",
    ) -> dict[str, Any]:
        """Visible entries whose current period began after `since`, by source.
        The same rule `records(created_since=)` filters on, so the count and
        the rows behind it cannot disagree."""
        params: dict[str, Any] = {
            "uid": str(subject_id),
            "since": since,
            "kind": target_kind,
            "reported": REPORTED_KINDS,
        }
        kind_clause = "(:kind = 'all' OR o.kind = :kind)"
        if not self._reported:
            kind_clause += " AND o.kind <> ALL(:reported)"
        rows = await execute_query(
            f"""
            WITH RECURSIVE {_periods_cte(_WRITTEN_SINCE)}
            SELECT o.source_kind, COUNT(*) AS count
              FROM visible_periods p
              JOIN v_observation o ON o.id = p.visible_id
             WHERE p.period_start > :since AND {kind_clause}
             GROUP BY o.source_kind
             ORDER BY o.source_kind
            """,
            params,
            log_sql=False,
        ) or []
        buckets = [{"name": str(r["source_kind"]), "count": int(r["count"])} for r in rows]
        return {
            "since": since.isoformat(),
            "total_new": sum(r["count"] for r in buckets),
            "by_source": buckets,
        }

    def _kinds(self, params: dict[str, Any]) -> str:
        if self._reported:
            return ""
        params["reported_kinds"] = REPORTED_KINDS
        return " AND o.kind <> ALL(:reported_kinds)"

    # --- subject-level facts -------------------------------------------------

    async def tz(self, subject_id: str) -> str:
        """The subject's IANA zone, `"UTC"` when unset. Never the server's zone
        and never the session's: a window is the person's day."""
        return await user_tz(subject_id)

    async def series_units(self, subject_id: str, series_ids: list[str]) -> dict[str, SeriesUnit]:
        """The one unit each series is read in for this request's reader
        (module docstring, "Units"), with every unit the person's numeric
        readings in it are printed in: never the window's, so a series reads
        in one unit in every view and every window. A series with no unit at
        all is absent."""
        return (await self._series_facts(subject_id, series_ids))[0]

    async def _series_facts(
        self, subject_id: str, series_ids: list[str]
    ) -> tuple[dict[str, SeriesUnit], dict[str, tuple[str, str]]]:
        """`series_units`, and each series' first and last local day over the
        whole record (`_with_record_days`): one pass over the same readings."""
        wanted = sorted({s for s in series_ids if s})
        if not wanted:
            return {}, {}
        rows = await execute_query(
            f"""
            WITH printed AS MATERIALIZED (
                SELECT o.series_id, o.unit_ucum,
                       o.value_num IS NOT NULL AND COALESCE(o.unit_ucum, '') <> '' AS measured,
                       COUNT(*) AS n,
                       MAX(o.observed_start) AS latest,
                       MIN(o.local_date) AS first_day,
                       MAX(o.local_date) AS last_day,
                       MAX({_IN_TIME}) AS newest,
                       MAX({_IN_TIME}) FILTER (WHERE o.code_system = :loinc) AS newest_loinc,
                       BOOL_AND(o.modality = :device) AS device_only
                  FROM v_observation o
                 WHERE o.user_id = :uid AND o.series_id = ANY(:sids)
                 GROUP BY 1, 2, 3
            ), newest AS MATERIALIZED (
                SELECT DISTINCT ON (o.id) o.id, o.unit_text, o.code_system, o.code, o.display
                  FROM v_observation o
                 WHERE o.id = ANY(ARRAY(SELECT newest[2] FROM printed UNION SELECT newest_loinc[2] FROM printed))
            )
            SELECT p.series_id, p.unit_ucum, p.measured, p.n, p.latest, p.device_only,
                   to_char(p.first_day, 'YYYY-MM-DD') AS first_day, to_char(p.last_day, 'YYYY-MM-DD') AS last_day,
                   r.unit_text AS label, r.code_system, r.code, r.display, l.code AS loinc
              FROM printed p
              JOIN newest r ON r.id = p.newest[2]
              LEFT JOIN newest l ON l.id = p.newest_loinc[2]
            """,
            {"uid": str(subject_id), "sids": wanted, "loinc": standardize.LOINC_SYSTEM,
             "device": MODALITY_DEVICE},
            log_sql=False,
        ) or []
        groups: dict[str, list[dict]] = {}
        record: dict[str, tuple[str, str]] = {}
        for r in rows:
            sid = r["series_id"]
            if r.get("measured", True):
                groups.setdefault(sid, []).append(r)
            if r.get("first_day") and r.get("last_day"):
                first, last = record.get(sid, (r["first_day"], r["last_day"]))
                record[sid] = (min(first, r["first_day"]), max(last, r["last_day"]))
        profile = unit_profile()
        return {sid: _series_unit(found, profile) for sid, found in groups.items()}, record

    async def on_read(self, subject_id: str) -> None:
        """The read-time refresh seam: a no-op here, because this deployment
        aggregates in a background worker. It stays on the port for a
        consumer that recomputes dirty windows before answering."""
        return None

    # --- the six leaves ------------------------------------------------------

    async def catalog(self, subject_id: str, window: query.Window | None, *, cap: int = CATALOG_MAX) -> list[dict]:
        """What this person actually has, one row per series.

        `total` rides on every row (a window function runs before LIMIT), so a
        truncated page can say how much it left out.
        """
        params: dict[str, Any] = {"uid": str(subject_id), "cap": cap, "reported": REPORTED_KINDS}
        where = self._kinds(params) + _window_clause(params, window)
        rows = await execute_query(
            f"""
            WITH held AS MATERIALIZED (
                SELECT o.series_id,
                       MAX(o.kind) AS kind,
                       COUNT(*) AS count,
                       MIN(o.local_date) AS first_day,
                       MAX(o.local_date) AS last_day,
                       MAX({_IN_TIME}) AS newest,
                       MAX(o.reason) AS reason,
                       bool_or(o.modality = '{MODALITY_UNVERIFIED}') AS unverified,
                       bool_or(o.kind = ANY(:reported)) AS reported
                  FROM v_observation o
                 WHERE o.user_id = :uid {where}
                 GROUP BY o.series_id
            ), newest AS MATERIALIZED (
                SELECT DISTINCT ON (o.id) o.* FROM v_observation o
                 WHERE o.id = ANY(ARRAY(SELECT newest[2] FROM held))
            )
            SELECT h.series_id,
                   h.series_id NOT LIKE 'local:%' AS standard,
                   r.code_system, r.code, COALESCE(r.display, r.name_text) AS display, r.name_text AS name,
                   h.kind, h.count,
                   COUNT(*) OVER () AS total,
                   to_char(h.first_day, 'YYYY-MM-DD') AS first_date,
                   to_char(h.last_day, 'YYYY-MM-DD') AS last_date,
                   r.value_text AS latest_value, r.unit_text AS unit, r.unit_ucum AS latest_ucum,
                   r.value_num AS latest_num, r.comparator AS latest_comparator,
                   r.value_canonical AS latest_canonical, r.unit_canonical AS latest_base,
                   h.reason, h.unverified, h.reported
              FROM held h
              JOIN newest r ON r.id = h.newest[2]
             ORDER BY h.reported DESC, COALESCE(r.display, r.name_text), h.series_id
             LIMIT :cap
            """,
            params,
            log_sql=False,
        ) or []
        unit_of = await self.series_units(subject_id, [r["series_id"] for r in rows])
        return [_catalog_row(r, unit_of.get(r["series_id"])) for r in rows]

    async def readings(
        self, subject_id: str, sel: query.Selection, window: query.Window, *, limit: int, flagged_only: bool = False
    ) -> list[dict]:
        """Individual readings, newest first, capped per series. `total` per
        series comes from the same statement. `file_key` is the handle back
        to the ORIGINAL report.

        `raw` is one of `query.SUBDAY_VIEWS`, so `window` may carry a local
        date-time bound: `_subday_window_clause` keeps `_window_clause`'s
        day filter for every bound and narrows further, by each row's own
        local wall clock, only when one does (#303).

        `flagged_only` keeps the rows `_flag_of` flags, before the cap and
        `total`, so both count flagged readings."""
        names = await self._resolve(subject_id, sel, window, flagged_only=flagged_only)
        if not names:
            return []
        params: dict[str, Any] = {
            "uid": str(subject_id), "names": names, "limit": max(1, int(limit)),
            "reported": REPORTED_KINDS,
        }
        where = _subday_window_clause(params, window) + (f" AND {_FLAGGED}" if flagged_only else "")
        rows = await execute_query(
            f"""
            SELECT * FROM (
                SELECT o.id, o.series_id, o.display, o.name_text, o.value_text, o.unit_text,
                       o.ref_text, o.ref_low, o.ref_high, o.flag_text, o.value_num, o.unit_ucum,
                       o.value_canonical, o.unit_canonical, o.comparator,
                       {_LOCAL_TIME} AS local_time,
                       o.tz, o.local_date, o.modality, o.code_system, o.code, o.elected, o.outcome,
                       {_REPORTED_COLUMNS},
                       {_FILE_KEY} AS file_key, {_FILE_NAME}, {_VERBATIM},
                       COUNT(*) OVER (PARTITION BY o.series_id) AS total,
                       ROW_NUMBER() OVER (PARTITION BY o.series_id ORDER BY o.observed_start DESC, o.id DESC) AS rn
                  FROM v_observation o
                {_FILE_JOIN} {_VERBATIM_JOIN}
                 WHERE o.user_id = :uid AND o.series_id = ANY(:names) {where}
            ) s
            WHERE rn <= :limit
            ORDER BY series_id, local_time DESC
            """,
            params,
            log_sql=False,
        ) or []
        unit_of, record = await self._series_facts(subject_id, names)
        return _with_record_days([_reading_row(r, unit_of.get(r["series_id"])) for r in rows], record)

    async def buckets(
        self, subject_id: str, sel: query.Selection, window: query.Window, *, resolution: str, limit: int
    ) -> list[dict]:
        """One point per bucket, the newest `limit` per series, oldest first.
        Day and coarser read the day authority. `total` per series comes from
        the same statement, as for `readings`."""
        names = await self._resolve(subject_id, sel, window)
        if not names:
            return []
        unit_of, record = await self._series_facts(subject_id, names)
        if resolution in _SUBDAY_TRUNC:
            rows = await self._subday_buckets(subject_id, names, window, resolution, limit, unit_of)
        else:
            rows = await self._day_buckets(subject_id, names, window, resolution, limit, unit_of)
        return _with_record_days([_bucket_row(r, unit_of.get(r["series_id"])) for r in rows], record)

    async def stats(self, subject_id: str, sel: query.Selection, window: query.Window, *,
                    value_min: float | None = None, value_max: float | None = None) -> list[dict]:
        """count/min/max/avg/median/stddev/sum/first/last/change over the WHOLE
        window, in SQL, over `_STATS_CTE`: a day with an elected authority
        counts once, as that value; any other day counts every reading.

        `sum` is over the same values as `avg`, in the same unit. Without it a
        total over more than `query.ROW_CAP` readings (a year of exercise logs)
        could only be rebuilt as avg x count, which a model rarely did.

        `first_date`/`last_date` are the readings' stored local days, as the
        catalogue's are. They were the UTC date of the instant, so a report
        filed at local midnight in Asia/Shanghai showed the day before: a
        ferritin of 2026-03-05 came back as 2026-03-04 and a model repeated it
        (benchmarks/local_models, qa3).

        Which of the two a day is was already decided on the write side, so
        the caller is not asked. It used to be: `resolution=raw` counted every
        reading, which averages a watch's and a phone's step totals for the
        same Tuesday together, and `resolution=day` kept the newest reading of
        an unelected day, which drops a morning blood pressure when an evening
        one follows. Neither is a choice a model can make from the question.
        """
        names = await self._resolve(subject_id, sel, window)
        if not names:
            return []
        unit_of, record = await self._series_facts(subject_id, names)
        params: dict[str, Any] = {"uid": str(subject_id), "names": names, "reported": REPORTED_KINDS,
                                  "vmin": value_min, "vmax": value_max, **_unit_params(unit_of)}
        where = _window_clause(params, window)
        source = _STATS_CTE.format(where=where)
        rows = await execute_query(
            f"""
            {source}, held AS MATERIALIZED (
                SELECT series_id,
                       COUNT(*) AS count,
                       COUNT(value_num) AS numeric_count,
                       COUNT(value_num) - COUNT(value_std) AS unconverted,
                       {_STAT_BAND.format(agg="COUNT(*)")} AS count_in_range,
                       COUNT(DISTINCT local_date) AS days,
                       {_STAT_BAND.format(agg="COUNT(DISTINCT local_date)")} AS days_in_range,
                       MIN(value_std) AS min,
                       MAX(value_std) AS max,
                       AVG(value_std) AS avg,
                       {_STAT_MEDIAN} AS median,
                       {_STAT_STDDEV} AS stddev,
                       SUM(value_std) AS sum,
                       MIN(in_time) AS oldest,
                       MAX(in_time) AS newest,
                       MIN(unit_ucum) <> MAX(unit_ucum) AS mixed_units,
                       bool_or(unverified) AS unverified,
                       bool_or(reported) AS reported
                  FROM base
                 GROUP BY series_id
            ), {_STATS_ENDS}
            SELECT h.*,
                   COALESCE(n.display, n.name_text) AS display, n.code_system, n.code,
                   f.value_text AS first, f.value_std AS first_std, f.unit_ucum AS first_ucum,
                   to_char(f.local_date, 'YYYY-MM-DD') AS first_date,
                   n.value_text AS last, n.value_std AS last_std, n.unit_ucum AS last_ucum,
                   to_char(n.local_date, 'YYYY-MM-DD') AS last_date
              FROM held h
              JOIN ends f ON f.id = h.oldest[2]
              JOIN ends n ON n.id = h.newest[2]
             ORDER BY COALESCE(n.display, n.name_text), h.series_id
            """,
            params,
            log_sql=False,
        ) or []
        differs = await self.ranges_differ(subject_id, names, window)
        for r in rows:
            r["ranges_differ"] = differs.get(str(r["series_id"]), False)
        return _with_record_days([_stats_row(r, unit_of.get(r["series_id"])) for r in rows], record)

    async def ranges_differ(self, subject_id: str, series_ids: list[str], window: query.Window) -> dict[str, bool]:
        """Per series, whether its readings inside `window` print more than
        one DISTINCT reference range once every bound is placed in the
        series' unit (`_ranges_differ`): a hospital's own cutoff, not this
        person's physiology, can be why one reading reads high and the next
        does not. A series with no printed range in `window` is absent.
        `stats()` merges this into its own rows by series id; `trend_rows`
        (kernel, pure) has no database to ask, so the tool layer
        (`agent/tools/health_indicators_service.py`) merges it into
        `trend_rows`' result the same way.

        It takes series ids, not a selection: both callers already have their
        rows, and resolving the keywords again read the whole record a second
        time (205 ms of a 448 ms trend over 300,000 readings, 2026-12-28).
        Units are read only for a series that prints two ranges: one range
        cannot differ, and a wearable's series, the long ones, prints none."""
        if not series_ids:
            return {}
        params: dict[str, Any] = {"uid": str(subject_id), "names": list(series_ids)}
        where = _window_clause(params, window)
        rows = await execute_query(
            f"""
            SELECT o.series_id,
                   ARRAY_AGG(DISTINCT (COALESCE(o.ref_low::text, '') || '|' || COALESCE(o.ref_high::text, '') || '|'
                                        || COALESCE(o.unit_ucum, '') || '|' || COALESCE(o.code, '') || '|'
                                        || COALESCE(o.code_system, ''))) AS ref_variants
              FROM v_observation o
             WHERE o.user_id = :uid AND o.series_id = ANY(:names)
               AND (o.ref_low IS NOT NULL OR o.ref_high IS NOT NULL) {where}
             GROUP BY o.series_id
            """,
            params,
            log_sql=False,
        ) or []
        variants = {str(r["series_id"]): r.get("ref_variants") or [] for r in rows}
        unit_of = await self.series_units(subject_id, [sid for sid, seen in variants.items() if len(seen) > 1])
        return {sid: _ranges_differ(seen, unit_of.get(sid)) for sid, seen in variants.items()}

    async def latest(self, subject_id: str, sel: query.Selection, window: query.Window, *,
                     flagged_only: bool = False) -> list[dict]:
        """The most recent value per series INSIDE the window: the newest
        local day first, and that day's elected reading where it has one.
        Election only ranks readings of the same day; ranked first across
        days, an elected value from last month beat an unelected one from
        today, which `stats()` called the last.

        Only the rows of that day are read in full: every column of 186,000
        heart rates, with their files, went through one sort to answer "my
        latest heart rate" (1.4 s, 2026-12-28). The day is the record's last
        one (`_series_facts`), searched for only when the window excludes it.

        `flagged_only` drops the series whose most recent value has no flag.
        Applied to the readings instead, it would answer "what is out of
        range now" with last year's cholesterol, back in range since."""
        names = await self._resolve(subject_id, sel, window, flagged_only=flagged_only)
        if not names:
            return []
        unit_of, record = await self._series_facts(subject_id, names)
        params: dict[str, Any] = {"uid": str(subject_id), "names": names, "reported": REPORTED_KINDS}
        where = _window_clause(params, window)
        first, last = params.get("day_from", date.min), params.get("day_to", date.max)
        ends = {sid: date.fromisoformat(day) for sid, (_, day) in record.items()}
        inside = {sid: day for sid, day in ends.items() if first <= day <= last}
        params |= {"on_ids": list(inside), "on_days": list(inside.values()),
                   "searched": [sid for sid in names if sid not in inside]}
        rows = await execute_query(
            f"""
            WITH newest AS MATERIALIZED (
                SELECT * FROM unnest(CAST(:on_ids AS text[]), CAST(:on_days AS date[])) AS d(series_id, day)
                UNION ALL
                SELECT o.series_id, MAX(o.local_date) FROM v_observation o
                 WHERE o.user_id = :uid AND o.series_id = ANY(:searched) {where}
                 GROUP BY o.series_id
            )
            SELECT DISTINCT ON (o.series_id)
                   o.id, o.series_id, o.display, o.name_text, o.value_text, o.unit_text, o.ref_text, o.ref_low,
                   o.ref_high, o.flag_text, o.value_num, o.comparator, o.unit_ucum,
                   o.value_canonical, o.unit_canonical, o.code_system, o.code, o.local_date, o.elected, o.modality,
                   o.outcome, {_REPORTED_COLUMNS},
                   {_FILE_KEY} AS file_key, {_FILE_NAME}, {_VERBATIM},
                   {_LOCAL_TIME} AS local_time
              FROM newest d
              JOIN v_observation o ON o.series_id = d.series_id AND o.local_date = d.day
            {_FILE_JOIN} {_VERBATIM_JOIN}
             WHERE o.user_id = :uid AND o.series_id = ANY(:names) {where}
             ORDER BY o.series_id, o.elected DESC, o.observed_start DESC, o.id DESC
            """,
            params,
            log_sql=False,
        ) or []
        out = _with_record_days([_latest_row(r, unit_of.get(r["series_id"])) for r in rows], record)
        return [row for row in out if row["flag"]] if flagged_only else out

    # --- helpers -------------------------------------------------------------

    async def _resolve(self, subject_id: str, sel: query.Selection, window: query.Window | None, *,
                       flagged_only: bool = False) -> list[str]:
        """A `Selection` to the series ids this person HAS. Never the global
        vocabulary: "do I have HbA1c" is about this person's record. Nothing
        selected is no series, or with `flagged_only` every one that has a
        flagged reading in `window`."""
        if sel.indicators:
            return await self._by_names(subject_id, list(sel.indicators))
        if sel.keywords:
            return await self._by_keywords(subject_id, sel.keywords, window)
        return await self._with_a_flag(subject_id, window) if flagged_only else []

    async def _with_a_flag(self, subject_id: str, window: query.Window | None) -> list[str]:
        """The series of the whole record holding a flagged reading in `window`."""
        params: dict[str, Any] = {"uid": str(subject_id)}
        where = self._kinds(params) + _window_clause(params, window)
        rows = await execute_query(
            f"SELECT DISTINCT o.series_id FROM v_observation o WHERE o.user_id = :uid AND {_FLAGGED} {where}",
            params,
            log_sql=False,
        ) or []
        return sorted(str(r["series_id"]) for r in rows)

    async def _by_names(self, subject_id: str, names: list[str]) -> list[str]:
        """Exact selectors: a series id, a code, a display name, a printed name,
        or the name a reader is shown (`label`, in the request's language or in
        English). The model reads the label and asks again by it, so a label
        that selected nothing would make the answer it just read unreachable.

        A generated `daily{Total,Sum}{Indicator}` name that is now stored under
        its source's own LOINC code instead (`observations.catalog_alias`,
        #333) is still how an older conversation or a tool built before the
        switch may ask for it; `_with_generated_codes` adds that code to the
        selectors so asking by the generated name still finds the row.

        A LOINC code selects its whole series (`standardize.series_of`): a
        series is named by the code of the reader's unit (`_series_unit`,
        #390), 2093-3 for an English reader of cholesterol, which need not be
        a code any of this person's own readings carries."""
        params: dict[str, Any] = {
            "uid": str(subject_id),
            "names": _with_generated_codes(names) + [sid for n in names if (sid := standardize.series_of(n))],
            "lower": [n.lower() for n in names],
            "keys": [standardize.name_key(n) for n in names],
        }
        kinds = self._kinds(params)
        rows = await execute_query(
            f"""
            SELECT DISTINCT o.series_id, o.code, lower(o.display) AS display, o.name_key
              FROM v_observation o
             WHERE o.user_id = :uid{kinds}
               AND (o.series_id = ANY(:names) OR o.code = ANY(:names)
                    OR lower(o.display) = ANY(:lower) OR o.name_key = ANY(:keys))
            """,
            params,
            log_sql=False,
        ) or []
        found = [str(r["series_id"]) for r in rows]
        answered = {str(r[k]) for r in rows for k in ("series_id", "code", "display", "name_key") if r[k]}
        rest = {n.lower() for n in names
                if not {n, n.lower(), standardize.name_key(n)} & answered}
        if rest:
            found += [sid for label, sid in await self._labels(subject_id, None) if label.lower() in rest]
        return list(dict.fromkeys(found))

    async def _labels(self, subject_id: str, window: query.Window | None) -> list[tuple[str, str]]:
        """`(label, series_id)` for every name a series answers to: the printed
        ones, the catalogue's display, and the label a reader is shown, in the
        request's language and in English (`standardize.label_for`), for the
        codes its readings carry and for the code that names the reader's
        unit (`standardize.display_unit`)."""
        params: dict[str, Any] = {"uid": str(subject_id)}
        where = self._kinds(params) + _window_clause(params, window)
        rows = await execute_query(
            # The display name joins after the grouping: grouped by it as well,
            # the estimated number of groups sent the whole record to a sort
            # (175 ms against 105 for 300,000 readings, 2026-12-28).
            f"SELECT g.series_id, g.name_text, c.display, g.code_system, g.code"
            f"  FROM (SELECT o.series_id, o.name_text, o.release, o.code_system, o.code FROM v_observation o"
            f"         WHERE o.user_id = :uid {where}"
            f"         GROUP BY o.series_id, o.name_text, o.release, o.code_system, o.code) g"
            f"  LEFT JOIN th_concept c ON c.release = g.release AND c.code_system = g.code_system AND c.code = g.code",
            params,
            log_sql=False,
        ) or []
        languages = dict.fromkeys((request_language(), "en"))
        profile = unit_profile()
        out: list[tuple[str, str]] = []
        for r in rows:
            sid = str(r["series_id"])
            codes = [(r["code_system"] or "", r["code"] or "")]
            shown = standardize.display_unit(r["code"], profile) if r["code_system"] == standardize.LOINC_SYSTEM else None
            if shown is not None:
                codes.append((standardize.LOINC_SYSTEM, shown.code))
            names = [r["name_text"], r["display"], shown.display if shown else "",
                     *(standardize.label_for(system, code, lang) for system, code in codes for lang in languages)]
            out += [(str(n), sid) for n in dict.fromkeys(names) if n]
        return out

    async def _by_keywords(self, subject_id: str, keywords: tuple[str, ...], window: query.Window | None) -> list[str]:
        """Free text to the person's own series, in two tiers per keyword: a
        lexical rank over their printed and display names (free, deterministic,
        scoped to what they have), then the series the offline resolvers' codes
        name, matched against their series, which reaches the same place with
        no key at all.

        The tiers are per keyword: in ["血压", "头痛"] a lexical hit on the
        first must not stop the second from reaching an entry written 头疼,
        which only the code (NS01) connects.

        A name can belong to several series: a lab's fasting glucose and a
        CGM's, a clinic's weight and a scale's. A name that matches brings
        every series printed or displayed under it, so the model sees them all
        and tells them apart by their rows (series, file, modality)."""
        kws = [k.strip() for k in keywords if k and k.strip()]
        if not kws:
            return []
        labels = await self._labels(subject_id, window)
        by_label: dict[str, list[str]] = {}
        for label, sid in labels:
            by_label.setdefault(label, []).append(sid)
        found: list[str] = []
        for kw in kws:
            ranked = [
                sid
                for label in query.rank_catalog(kw, list(by_label), limit=MAX_KEYWORD_NAMES)
                for sid in by_label[label]
            ]
            if not ranked:
                named = self._series_for(kw)
                ranked = [sid for _label, sid in labels if sid in named]
            found.extend(ranked)
        return list(dict.fromkeys(found))[:MAX_KEYWORD_NAMES]

    def _series_for(self, keyword: str) -> set[str]:
        """The series one keyword names: LOINC always, and the two ICPC-3 axes
        when reported entries are in scope. Each resolver abstains on what is
        not its own, so 头痛 yields only NS01 and 血压 only a LOINC series.

        A series, not a code. The resolver answers a NAME with one code, and
        a reading is coded by its unit too: "triglycerides" resolves to 2571-8
        (mass) and a reading printed in mmol/L is 14927-8 (moles), so matching
        codes missed it (1.5.4 local-model evaluation). The series is where the
        writer files both (`standardize.series_of`), mass and moles, with or
        without a method."""
        named: set[str] = set()
        try:
            from mirobody.kernel.resolver import resolve
            hit = resolve(keyword)
            if hit.resolved and hit.loinc and hit.method == "lexical":
                series = standardize.series_of(hit.loinc)
                if series:
                    named.add(series)
        except Exception as e:
            logger.warning("offline resolver unavailable in keyword recall: error_type=%s", type(e).__name__,
                           exc_info=not is_driver_exception(e))
        if self._reported:
            for coding in (standardize.resolve_symptom(keyword), standardize.resolve_condition(keyword)):
                if coding.outcome == "coded" and coding.code:
                    named.add(coding.series_id)
        return named

    async def _subday_buckets(
        self, subject_id: str, names: list[str], window: query.Window, resolution: str, limit: int,
        unit_of: dict[str, SeriesUnit],
    ) -> list[dict]:
        params: dict[str, Any] = {"uid": str(subject_id), "names": names, "limit": max(1, int(limit)),
                                  **_unit_params(unit_of)}
        # Minute and hour (with `raw`, all of `query.SUBDAY_VIEWS`) are the
        # only views a bound finer than a day can reach at all:
        # `_window_clause`'s day-level filter would hand back the WHOLE day
        # regardless of the hour asked for, so a caller narrowing `end`
        # within a day got no fewer rows (#303).
        where = _subday_window_clause(params, window)
        trunc = _SUBDAY_TRUNC[resolution]
        # `min_at`/`max_at`: the clock time "when was it lowest between 2 and
        # 5am" needs, for `hour` buckets only (a `minute` bucket already is
        # its minute); ties go to the earliest. It is the clock of the row
        # that IS the extreme, so none when that row has none: a day figure
        # sits at local midnight and a window at its start ("lowest 48 at
        # 00:00", a local model, 1.6.2 release test); skipping such rows
        # paired a day figure's minimum with another reading's time.
        extremes = (
            ", (array_agg(clock ORDER BY value_std ASC, local_ts ASC))[1] AS min_at,"
            " (array_agg(clock ORDER BY value_std DESC, local_ts ASC))[1] AS max_at"
        ) if resolution == "hour" else ""
        # A day figure (`grain='day'`, Apple's daily minimum heart rate) has
        # no hour either: its bucket is labelled with the date alone, since
        # even without `min_at` the `00:00` label led a local model to answer
        # "lowest 48 at 00:00" (1.6.2 release test).
        clock = (
            f", CASE WHEN o.grain IN ('{GRAIN_DAY}', '{GRAIN_WINDOW}') THEN NULL"
            f" ELSE to_char({_LOCAL_TS}, 'HH24:MI') END AS clock, {_LOCAL_TS} AS local_ts"
        ) if resolution == "hour" else ""
        return await execute_query(
            f"""
            WITH base AS (
                SELECT o.series_id, o.display, o.name_text, o.code_system, o.code, {_VALUE_STD}, {_UNVERIFIED_ROW},
                       o.grain = '{GRAIN_DAY}' AS day_figure,
                       date_trunc('{trunc}', {_LOCAL_TS}) AS at{clock}
                  FROM v_observation o{_SERIES_UNIT_JOIN}
                 WHERE o.user_id = :uid AND o.series_id = ANY(:names) AND o.value_num IS NOT NULL {where}
            ), grouped AS (
                SELECT series_id, {_LATEST_IDENTITY},
                       CASE WHEN bool_and(day_figure) THEN to_char(at, 'YYYY-MM-DD')
                            ELSE to_char(at, 'YYYY-MM-DD HH24:MI') END AS period,
                       COUNT(*) AS n,
                       AVG(value_std) AS avg,
                       MIN(value_std) AS min,
                       MAX(value_std) AS max{extremes},
                       false AS elected,
                       bool_or(unverified) AS unverified,
                       {_BUCKET_BUDGET.format(bucket="at")}
                  FROM base
                 GROUP BY series_id, at
            )
            SELECT * FROM grouped WHERE rn <= :limit ORDER BY series_id, period
            """,
            params,
            log_sql=False,
        ) or []

    async def _day_buckets(
        self, subject_id: str, names: list[str], window: query.Window, resolution: str, limit: int,
        unit_of: dict[str, SeriesUnit],
    ) -> list[dict]:
        """Day and coarser: one row per (series, bucket), from the day
        authority where one has been elected and the newest reading of the
        day otherwise, which `provenance` reports."""
        params: dict[str, Any] = {
            "uid": str(subject_id), "names": names, "reported": REPORTED_KINDS, "limit": max(1, int(limit)),
            **_unit_params(unit_of),
        }
        where = _window_clause(params, window)
        trunc = _DAY_TRUNC[resolution]
        bucket = f"date_trunc('{trunc}', at::timestamp)"
        return await execute_query(
            f"""
            {_DAY_AUTHORITY_CTE.format(where=where)}, std AS (
                SELECT o.*, {_VALUE_STD} FROM base o{_SERIES_UNIT_JOIN}
            ), grouped AS (
                SELECT series_id, {_LATEST_IDENTITY},
                       to_char({bucket}, 'YYYY-MM-DD') AS period,
                       COUNT(*) AS n,
                       AVG(value_std) AS avg,
                       MIN(value_std) AS min,
                       MAX(value_std) AS max,
                       bool_or(elected) AS elected,
                       bool_or(unverified) AS unverified,
                       bool_or(reported) AS reported,
                       {_BUCKET_BUDGET.format(bucket=bucket)}
                  FROM std
                 GROUP BY series_id, {bucket}
            )
            SELECT * FROM grouped WHERE rn <= :limit ORDER BY series_id, period
            """,
            params,
            log_sql=False,
        ) or []


#: Every reading in the window, as the columns the statistics read.
#: What a statistic counts: per (series, local day), the elected authority
#: alone where the write side elected one, every reading otherwise.
_STATS_CTE = f"""
WITH day_rows AS (
    SELECT o.series_id, o.local_date, o.value_num, o.unit_ucum, {_VALUE_STD}, {_IN_TIME} AS in_time, o.elected,
           o.kind = ANY(:reported) AS reported, {_UNVERIFIED_ROW},
           bool_or(o.elected) OVER (PARTITION BY o.series_id, o.local_date) AS day_elected
      FROM v_observation o{_SERIES_UNIT_JOIN}
     WHERE o.user_id = :uid AND o.series_id = ANY(:names) {{where}}
), base AS (
    SELECT * FROM day_rows WHERE elected OR NOT day_elected
)"""

#: The oldest and the newest reading of each `held` series, in full: the only
#: rows of a statistic whose text is read. Carried by every row instead, seven
#: columns of a three-year heart rate were sorted ten times (750 ms against
#: 450, 2026-12-28).
_STATS_ENDS = f"""
ends AS MATERIALIZED (
    SELECT DISTINCT ON (o.id)
           o.id, o.display, o.name_text, o.code_system, o.code, o.value_text, o.unit_ucum, o.local_date, {_VALUE_STD}
      FROM v_observation o{_SERIES_UNIT_JOIN}
     WHERE o.id = ANY(ARRAY(SELECT oldest[2] FROM held UNION SELECT newest[2] FROM held))
)"""

#: The two window columns a bucket statement adds over its grouped rows:
#: how many buckets each series has (window functions run after GROUP BY, so
#: this counts buckets, not readings) and each bucket's rank from the newest.
#: `{bucket}` is the GROUP BY expression, since a window's ORDER BY may not
#: name an output alias.
_BUCKET_BUDGET = (
    "COUNT(*) OVER (PARTITION BY series_id) AS total,"
    " ROW_NUMBER() OVER (PARTITION BY series_id ORDER BY {bucket} DESC) AS rn"
)

#: One row per (series, local day): the elected authority where one exists,
#: the newest reading of that day otherwise (`_IN_TIME`, elected first).
_DAY_AUTHORITY_CTE = f"""
WITH base AS (
    SELECT DISTINCT ON (o.id)
           o.id, o.series_id, o.display, o.name_text, o.code_system, o.code, o.local_date::timestamp AS at,
           o.value_text, o.value_num, o.value_canonical, o.unit_ucum, o.unit_canonical, o.elected,
           o.kind = ANY(:reported) AS reported,
           {_UNVERIFIED_ROW}
      FROM v_observation o
     WHERE o.id = ANY(ARRAY(
           SELECT (MAX(ARRAY[o.elected::int::bigint, (DATE_PART('epoch', o.observed_start) * 1000000)::bigint, o.id]))[3]
             FROM v_observation o
            WHERE o.user_id = :uid AND o.series_id = ANY(:names) {{where}}
            GROUP BY o.series_id, o.local_date))
)"""


# --- row shapers (pure) ------------------------------------------------------


def _window_clause(params: dict[str, Any], window: query.Window | None) -> str:
    """The window as SQL: an equality on the stored local day, inclusive at
    both ends. Every row has one, so there is only `tz_exact`."""
    if window is None or not (window.start or window.end):
        return ""
    params["day_from"] = _date_of(window.start_ms, window.tz)
    params["day_to"] = _date_of(window.end_ms - 1, window.tz)
    return " AND o.local_date BETWEEN :day_from AND :day_to"


def _subday_window_clause(params: dict[str, Any], window: query.Window | None) -> str:
    """`_window_clause`'s day filter, for every bound including a date-only
    one - unchanged, so the day boundary reads EXACTLY what every other view
    reads, each row by its own stored `local_date`. A bound that also
    carries a time of day (`query.SUBDAY_VIEWS`: `raw`, `minute`, `hour`)
    narrows further with a SECOND filter on the row's own local wall clock,
    `_LOCAL_TS`: the same expression a bucket's `period` and a raw row's
    `local_time` are both labelled from. Shared by `readings()` (`raw`) and
    `PostgresHealthQuery._subday_buckets` (`minute`/`hour`).

    That second filter is built from the bound's TEXT (`window.start`/
    `window.end`, naive local values), never from `start_ms`/`end_ms`: those
    are instants resolved in the ACCOUNT's CURRENT zone
    (`query.resolve_window`'s `tz`), but a row's own recorded `tz` can
    differ - after travel, or an Apple export imported with the default
    `--tz UTC` for a person whose profile reads Asia/Shanghai - and
    `_LOCAL_TS` already reads each row in ITS OWN zone. Comparing an
    absolute instant instead made these views disagree with `view=day`
    about which calendar day a row was even on (review of #303, commit 1)."""
    clause = _window_clause(params, window)
    if window is None:
        return clause
    if len(window.start) == 16:
        params["local_from"] = datetime.strptime(window.start, "%Y-%m-%dT%H:%M")
        clause += f" AND ({_LOCAL_TS}) >= :local_from"
    if len(window.end) == 16:
        params["local_to"] = datetime.strptime(window.end, "%Y-%m-%dT%H:%M") + timedelta(minutes=1)
        clause += f" AND ({_LOCAL_TS}) < :local_to"
    return clause


def _date_of(ms: int, tz: str) -> date:
    return datetime.fromtimestamp(ms / 1000, zone_for(tz)).date()


def _identity(r: dict, facets: bool = False) -> dict:
    """`indicator` is LOINC's long name and stays what callers select by: two
    series can share one plain name (serum and whole-blood glucose are both
    葡萄糖). A coded row also gets, in the request's language, `label`, the name
    a person reads (`standardize.label_for`: 血红蛋白, `Hemoglobin, Blood`, and for
    a device metric 深睡比例 rather than `dailyDeepSleepPercentage`). With
    `facets`, a LOINC row says what the code measures, axis by axis (specimen
    全血, property 质量浓度): the long name's content without its brackets. Only a
    catalogue row asks for those: they describe the code, so on every one of 200
    readings they would be the same dict 200 times.

    A device-namespace code never has a `th_concept` row of its own
    (`observations._write_concept` always skips one whose display is just the
    code echoed back, which is what every device coding sets its display to:
    `standardize.code`'s device branch), so `r["display"]` reaching here has
    already fallen all the way back to the printed `name_text` at the SQL
    layer that built `r`. For a device code the CODE is preferred over that
    instead: it is already the name with any `.source` suffix an aggregator
    or a phone push appended stripped off (`observations.catalog_alias`), so
    a generated daily figure selects by `dailyMinOxygenSaturations`, never
    `dailyMinOxygenSaturations.apple_health_export` (#333)."""
    system, code = r.get("code_system") or "", r.get("code") or ""
    if system == metrics.SYSTEM_DEVICE and code:
        indicator = code
    else:
        indicator = r.get("display") or r.get("name") or r.get("name_text") or ""
    out = {"indicator": indicator, "series": r.get("series_id") or "", "system": system, "code": code}
    label = standardize.label_for(out["system"], out["code"], request_language())
    if label:
        out["label"] = label
    if facets and out["system"] == standardize.LOINC_SYSTEM and out["code"]:
        names = standardize.names_for(out["code"], request_language())
        if names is not None and names.facets:
            out["facets"] = dict(names.facets)
    return out


def _reported(r: dict) -> dict:
    """The columns only a reported row has. Empty for a reading, so a table of
    readings renders exactly as it did before reported rows existed."""
    if not r.get("reported"):
        return {}
    coded = r.get("outcome", "coded") == "coded"
    return {
        "name": r.get("name_text") or "",
        "kind": r.get("kind") or "",
        "reason": "" if coded else (r.get("reason") or ""),
        "note": _text(r.get("note")),
        "provenance": PROVENANCE_REPORTED,
    }


def _catalog_row(r: dict, su: SeriesUnit | None = None) -> dict:
    latest = _in_series_unit({
        "value_text": r.get("latest_value"), "unit_text": r.get("unit"), "unit_ucum": r.get("latest_ucum"),
        "value_num": r.get("latest_num"), "comparator": r.get("latest_comparator"),
        "value_canonical": r.get("latest_canonical"), "unit_canonical": r.get("latest_base"),
        "code": r.get("code"), "code_system": r.get("code_system"),
    }, su)
    return {
        **_identity(r if latest.get("unit_differs") else _as_series(r, su), facets=True),
        "standard": bool(r.get("standard")),
        "name": r.get("name") or "",
        "kind": r.get("kind") or "",
        "count": int(r.get("count") or 0),
        "unit": latest["unit"],
        "latest_value": latest["value"],
        "first_date": r.get("first_date") or "",
        "last_date": r.get("last_date") or "",
        "total": int(r.get("total") or 0),
        "reason": r.get("reason") or "",
        "day_known": True,
        "unverified": bool(r.get("unverified")),
        **({"provenance": PROVENANCE_REPORTED} if r.get("reported") else {}),
    }


def _reading_row(r: dict, su: SeriesUnit | None = None) -> dict:
    shown = _in_series_unit(r, su)
    return {
        # Every reading of a series names it one way, the way its other views
        # do: a sibling code (another method, the mass twin) is the series'
        # here and the reading's own in `printed`. Only a reading whose unit
        # does not convert keeps its code, which says what that unit measures.
        **_identity(r if shown.get("unit_differs") else _as_series(r, su)),
        "time": _text(r.get("local_time")),
        "date": _text(r.get("local_date")),
        # `value`, `unit` and `ref` are in the series' unit; what the report
        # printed is `printed` (`_in_series_unit`). The range is there because
        # without one a model judged against a range it remembered (1.5.4
        # local runs). The flag is high or low as the stored value compares
        # against the stored range, else as the report printed it (`_flag_of`).
        **shown,
        "flag": _flag_of(r),
        "value_canonical": number(r.get("value_canonical")),
        "unit_canonical": r.get("unit_canonical") or "",
        # `file_key` opens the document; `file` is what a person calls it. The
        # model used to be handed only the key and cited
        # "web_uploads/17eaf4f6-…-edbee3267ea6.pdf" as the source of a value.
        "file": _text(r.get("file_name")) or (r.get("file_key") or ""),
        "file_key": r.get("file_key") or "",
        "row_id": r.get("id"),
        "modality": r.get("modality") or "",
        "total": int(r.get("total") or 0),
        "day_known": True,
        "provenance": "elected:day_authority" if r.get("elected") else "measured",
        # Only a checked finding has it: False is the extraction's rendering
        # of the report, not its printed words (#405).
        **({"verbatim": r["verbatim"] == "pass"} if r.get("verbatim") else {}),
        **_reported(r),
    }


def _with_record_days(rows: list[dict], record: dict[str, tuple[str, str]]) -> list[dict]:
    """`rows`, each with the first and last local day its series has a reading
    on, whatever the window: what the tool says a named window left out. They
    come with the unit, which reads the series' whole history anyway."""
    for row in rows:
        if days := record.get(row["series"]):
            row["record_days"] = days
    return rows


def _bucket_row(r: dict, su: SeriesUnit | None = None) -> dict:
    return {
        **_identity(_as_series(r, su)),
        "period": r.get("period") or "",
        "avg": number(r.get("avg")),
        "min": number(r.get("min")),
        "max": number(r.get("max")),
        # The local clock time (HH:MM) the minimum/maximum occurred, "hour"
        # buckets only (absent from `r` otherwise); a text field, never run
        # through `number()` or a series unit - a time of day is not a
        # quantity to convert.
        "min_at": _text(r.get("min_at")),
        "max_at": _text(r.get("max_at")),
        "n": int(r.get("n") or 0),
        "unit": su.label if su else (r.get("unit") or ""),
        "total": int(r.get("total") or 0),
        "day_known": True,
        "provenance": "elected:day_authority" if r.get("elected") else "measured",
        "unverified": bool(r.get("unverified")),
        **({"provenance": PROVENANCE_REPORTED} if r.get("reported") else {}),
    }


def _count(value: Any) -> int | None:
    return None if value is None else int(value)


def _end(r: dict, end: str, su: SeriesUnit | None) -> str:
    """A stats row's `first` or `last`, in the row's unit: as printed when it
    was printed in that unit, else converted. They were the printed values
    beside min..max in mol/L: `first=212, last=4.90, unit=mol/L` was the fall
    from 212 to 4.9 the web chart drew as well (#271). A text result
    ("Negative") stays as printed."""
    text, std, ucum = r.get(end), number(r.get(f"{end}_std")), r.get(f"{end}_ucum") or ""
    if su is None or std is None or not ucum or ucum == su.ucum:
        return _shown(text, su.label if su else r.get("unit"))
    return _like(std, _text(text), stored=bool(su.from_storage) and ucum == su.from_storage)


def _stats_row(r: dict, su: SeriesUnit | None = None) -> dict:
    out = {
        **_identity(_as_series(r, su)),
        "count": int(r.get("count") or 0),
        "numeric_count": int(r.get("numeric_count") or 0),
        # Readings whose unit does not convert to the series' and that no
        # statistic below counted (`unit_differs` on a raw row).
        "unconverted": int(r.get("unconverted") or 0),
        # A day count answers "how many days" exactly, which `count` does not:
        # a heart-rate series has many readings a day, and 392 of PHIA's 4,000
        # objective questions ask how many days something happened.
        "days": int(r.get("days") or 0),
        # None without a band, so a table without one does not carry a band
        # count that is only the whole count again.
        "count_in_range": _count(r.get("count_in_range")),
        "days_in_range": _count(r.get("days_in_range")),
        "min": number(r.get("min")),
        "max": number(r.get("max")),
        "avg": number(r.get("avg")),
        "median": number(r.get("median")),
        "stddev": number(r.get("stddev")),
        "sum": number(r.get("sum")),
        "first": _end(r, "first", su),
        "first_date": r.get("first_date") or "",
        "last": _end(r, "last", su),
        "last_date": r.get("last_date") or "",
        "unit": su.label if su else (r.get("unit") or ""),
        # Printed in more than one unit; every number above is in `unit`.
        "mixed_units": bool(r.get("mixed_units")),
        # More than one printed reference range once every bound is placed in
        # `unit` (`PostgresHealthQuery.ranges_differ`): a hospital's cutoff,
        # not a change in this person, so `min`/`max`/`avg` above must not be
        # read against any one reading's own range.
        "ranges_differ": bool(r.get("ranges_differ")),
        "day_known": True,
        "unverified": bool(r.get("unverified")),
        "provenance": PROVENANCE_REPORTED if r.get("reported") else "computed",
    }
    # `change` only when both ends are numbers: across "Positive" and
    # "Negative" there is no delta. Both are in the series' unit.
    first, last = number(r.get("first_std")), number(r.get("last_std"))
    if first is not None and last is not None:
        out["change"] = round(last - first, 4)
    return out


def _latest_row(r: dict, su: SeriesUnit | None = None) -> dict:
    """A reading row without the paging total: the latest value is the answer
    asked for most, and it carries the same range, flag and document. It keeps
    `row_id`, which an answer citing it resolves to (`collect/citations.py`)."""
    row = _reading_row(r, su)
    del row["total"]
    return row


def _text(value: object) -> str:
    return "" if value is None else str(value)


def _shown(value: object, unit: object) -> str:
    """The value without a copy of its unit. A value cell that printed its
    unit ("170 ms") is stored as printed beside the unit column ("ms"), and a
    page that sets the two side by side showed "170 ms ms"."""
    text, unit = _text(value).strip(), _text(unit).strip()
    if unit and text.casefold().endswith(unit.casefold()):
        # UCUM's dimensionless "1" is also a digit: "1.021" is a value, not
        # "1.02 1". A unit that starts with a digit needs a printed space.
        boundary = len(text) - len(unit)
        if unit[0].isdigit() and (boundary == 0 or not text[boundary - 1].isspace()):
            return _text(value)
        head = text[: -len(unit)].rstrip()
        if head[-1:].isdigit():
            return head
    return _text(value)


def _flag_of(r: dict) -> str:
    """`high` / `low` / `""` of one reading, the one place every reader asks
    (the chat tool, a citation, the records table and its export, the
    profile): a comparison of the stored `value_num` against `ref_low` /
    `ref_high`, the SAME row's printed range (`standardize.parse_range`, run
    at write time), never a comparison against the series' display unit.
    `value_num` and the two bounds are always in the unit the row itself was
    printed in, whichever unit `_in_series_unit` shows the reading in.

    The comparison wins whenever it is possible: a quantity with no
    comparator (`<0.5` is not one: the true value is only bounded, and
    guessing which side of a range an unknown sits on is exactly the
    judgement this function replaces) and a numeric low, a high, or both.
    `flag_text` (a flag the report printed: an arrow, a letter, a copied
    flag column; or, for a row no number can be compared, the kind this
    project still trusts an extraction's own word for: a qualitative
    result, a finding) is used only when the comparison cannot be made.

    A printed flag the numbers contradict (an arrow on a value the same
    row's range places inside it) is NOT kept. Asked which values were out
    of range, a small local model answered with every printed arrow plus an
    in-range glucose it had marked `high` itself with no arrow printed
    beside it (2026-11, this fix's evidence): the model's own word on a
    value disagreeing with its own row's numbers was already known
    untrustworthy (`indicator_store.value_and_flag`, 2026-10-13: an
    outpatient glucose with no printed range was stored `high` on the
    model's say-so alone), and `split_flag` already drops a bare `L`/`H`
    that the row's own numbers say is not a flag rather than keep it.
    Trusting the digits beside a flag that disagrees with them, over the
    flag, is the same rule for the same reason: the digits are what every
    other column here already reads off, and a flag glyph OCR can drop
    outright (this fix's other piece of evidence: a triglyceride's printed
    `↑` lost, storing no flag although its value and range both stored
    cleanly) is no less likely to misread than invert.

    `_FLAGGED` is this rule in SQL, for a query that keeps flagged rows only:
    change the two together."""
    value, comparator = number(r.get("value_num")), str(r.get("comparator") or "")
    low, high = number(r.get("ref_low")), number(r.get("ref_high"))
    if value is None or comparator or (low is None and high is None):
        return str(r.get("flag_text") or "")
    if high is not None and value > high:
        return "high"
    if low is not None and value < low:
        return "low"
    return ""


class SeriesUnit(NamedTuple):
    """The one unit a series is read in (module docstring, "Units"). `ucum`
    chooses and compares; `label` is what a reader sees: the person's newest
    printed spelling of that unit when they have readings in it, because UCUM
    spells a heart rate `/min`, a pressure `mm[Hg]` and a count `{#}`, else
    `standardize.unit_label` (`10*9/L` as 10^9/L).

    `ratios` holds, for each unit the person's numeric readings in this
    series are printed in and that converts, the line `(num, den, plus)`
    that takes a number in it to `ucum`: `value * num / den + plus` (`_line`),
    a `plus` because a temperature is affine (98.6 [degF] is 37 Cel). From
    `units.convert_value` with the reading's own code, for its molar mass. A
    unit missing from it does not convert, and no statistic counts its
    readings.

    `code_system`, `code` and `display` name a value in `ucum`. A value in
    mmol/L is a [Moles/volume] measurement: a converted reading, and a
    statistic over the series, is named by the moles code, not by the
    [Mass/volume] code its report was coded with, the mismatch that once had a
    model give 1558-6 beside 5.4 mmol/L (`agent/tools/_render.py`).

    `from_storage` is a device storage unit (`ms`, `s`, `J`) some of the
    series' readings are converted out of; empty otherwise. Only a reading in
    that unit was written by a decoder, whose value carries no printed
    precision (`_like`'s `stored`)."""

    ucum: str
    label: str
    ratios: dict[str, tuple[int, int, float]]
    code_system: str = ""
    code: str = ""
    display: str = ""
    from_storage: str = ""


#: Units a device decoder writes as a storage convenience rather than the unit
#: a person reads (`kernel/metrics.py` stores sleep durations in `ms`). Only a
#: unit group written entirely by device rows (`device_only`) counts: the same
#: `ms` on an ECG report is what the report printed. For a series read by
#: frequency (`_unit_by_frequency`), such a unit is replaced by the series'
#: code's first declared unit of the same dimension, or by
#: `standardize.device_reading_units`' for an uncoded series (#297).
_STORAGE_UNITS = frozenset({"ms", "s", "J"})


def _exact(factor: float) -> Fraction:
    """The simplest fraction within 2**-50 of `factor`. A conversion factor is
    a ratio of short decimals (1 ms is 1/3,600,000 h; 1 mg/dL of glucose is
    125/2252 mmol/L at 180.16 g/mol), and the float `units` computes it as is
    not: 0.001/3600 times 25,200,000 is 6.999999999999999."""
    exact = Fraction(factor)
    for limit in (10**6, 10**9, 10**12, 10**15, 10**18):
        found = exact.limit_denominator(limit)
        if found and abs(found - exact) <= abs(exact) * Fraction(1, 2**50):
            return found
    return exact


def _line(from_unit: str, to_unit: str, code: str = "") -> tuple[int, int, float] | None:
    """`(num, den, plus)` taking a number in `from_unit` to `to_unit`
    (`value * num / den + plus`), with `code`'s molar mass where the two cross
    mass and substance; None when they do not convert. Two points of
    `units.convert_value`, so a temperature converts too; `plus` is 0.0
    otherwise."""
    if from_unit == to_unit:
        return (1, 1, 0.0)
    zero = units.convert_value(0.0, from_unit, to_unit, loinc_code=code)
    one = units.convert_value(1.0, from_unit, to_unit, loinc_code=code)
    if zero is None or one is None:
        return None
    slope = _exact(one - zero)
    return (slope.numerator, slope.denominator, zero)


def _apply(line: tuple[int, int, float], value: float) -> float:
    return value * line[0] / line[1] + line[2]


def _unit_by_frequency(groups: list[dict], loinc: str) -> tuple[str, str, dict]:
    """`(ucum, label, coded group)` of a series read in its person's own unit:
    the one their reports print most often, the newest on a tie
    (`units.pick_display_unit`). For an uncoded series, and for a coded one
    whose reference unit none of this person's readings convert to.

    A device storage unit (`_STORAGE_UNITS`, `device_only`) gives way to the
    first unit of the same dimension the series' code declares
    (`standardize.loinc_units`: 93832-4 declares `h`), or, with no LOINC at
    all, that its catalogue name declares (`standardize.device_reading_units`,
    #297; `Metric.canonical` filed it under the name). A code that declares
    the storage unit itself (`112429-6` HRV in `ms`) keeps it."""
    ucum = units.pick_display_unit((g["unit_ucum"], int(g["n"]), g["latest"]) for g in groups)
    chosen = next(g for g in groups if g["unit_ucum"] == ucum)
    label = chosen.get("label") or ucum
    if ucum in _STORAGE_UNITS and chosen.get("device_only"):
        declared: tuple[str, ...] = ()
        if loinc:
            declared = standardize.loinc_units(loinc)
        elif chosen.get("code_system") == metrics.SYSTEM_DEVICE:
            declared = standardize.device_reading_units(chosen.get("code") or "")
        if declared and ucum not in declared:
            target = next((t for t in declared if _line(ucum, t, loinc) is not None), "")
            if target:
                existing = next((g for g in groups if g["unit_ucum"] == target), None)
                ucum, label = target, (existing or {}).get("label") or standardize.unit_label(target)
                chosen = existing or chosen
    coded = chosen if chosen.get("code") else next((g for g in groups if g.get("loinc")), chosen)
    return ucum, label, coded


def _series_unit(groups: list[dict], profile: str = standardize.PROFILE_US) -> SeriesUnit:
    """One series' `SeriesUnit` from its (unit, count, newest) groups, for a
    reader of `profile` (`standardize.unit_profile`).

    A coded series is read in its display unit (`standardize.display_unit`):
    decided by the vocabulary and the reader's language, the same for every
    person, never by which unit their reports printed most (#390). When none
    of this person's readings convert to it (an analyte whose molar mass is
    not carried yet, `units.molar_refusal`), the series falls back to their
    own unit rather than leave every reading out of every statistic."""
    loinc = next((g["loinc"] for g in groups if g.get("loinc")), "") or ""
    spec = standardize.display_unit(loinc, profile) if loinc else None
    if spec is not None and any(_line(g["unit_ucum"], spec.unit, g.get("loinc") or loinc) for g in groups):
        printed = next((g for g in groups if g["unit_ucum"] == spec.unit), None)
        ucum = spec.unit
        label = (printed or {}).get("label") or standardize.unit_label(ucum)
        identity = (standardize.LOINC_SYSTEM, spec.code, spec.display)
    else:
        ucum, label, coded = _unit_by_frequency(groups, loinc)
        identity = (coded.get("code_system") or "", coded.get("code") or "", coded.get("display") or "")
    ratios = {
        g["unit_ucum"]: line for g in groups
        if (line := _line(g["unit_ucum"], ucum, g.get("loinc") or loinc)) is not None
    }
    from_storage = next((
        g["unit_ucum"] for g in groups
        if g["unit_ucum"] in _STORAGE_UNITS and g.get("device_only") and g["unit_ucum"] != ucum
        and g["unit_ucum"] in ratios
    ), "")
    return SeriesUnit(ucum, label, ratios, *identity, from_storage)


def _as_series(r: dict, su: SeriesUnit | None) -> dict:
    """`r` named by its series' unit (`SeriesUnit`), when that unit has a code."""
    if su is None or not su.code:
        return r
    return {**r, "code_system": su.code_system, "code": su.code, "display": su.display or r.get("display")}


def _unit_params(found: dict[str, SeriesUnit]) -> dict[str, list]:
    """`found` as the arrays `_SERIES_UNIT_JOIN` unnests: one entry per series,
    and one per (series, unit that converts to it)."""
    ids = list(found)
    lines = [(sid, unit, line) for sid in ids for unit, line in found[sid].ratios.items() if unit != found[sid].ucum]
    # As text: a fraction's terms can pass bigint, and `numeric` takes any;
    # `plus` as its repr, the decimal `_convert` adds.
    return {"su_ids": ids, "su_ucum": [found[i].ucum for i in ids],
            "sr_ids": [sid for sid, _, _ in lines], "sr_unit": [unit for _, unit, _ in lines],
            "sr_num": [str(line[0]) for _, _, line in lines], "sr_den": [str(line[1]) for _, _, line in lines],
            "sr_plus": [repr(line[2]) for _, _, line in lines],
            "sr_stored": [unit == found[sid].from_storage for sid, unit, _ in lines]}


def _in_series_unit(r: dict, su: SeriesUnit | None) -> dict:
    """`value`, `unit` and `ref` of one reading in its series' unit, and
    `printed`, the name and those three as the report printed them and the
    code they were coded with: what a source view shows and the model never
    reads.

    A reading printed in the series' unit, or with no unit, keeps its printed
    value ("4.90" stays "4.90"). One in another unit is converted, its range
    with it (`ref_low`/`ref_high`, parsed when it was written), and marked
    `converted`: "212 mg/dL, <200" of a series read in mmol/L is "5.48",
    "<5.17". One that does not convert keeps its own unit and range and is
    marked `unit_differs`; no statistic counts it."""
    printed = {"name": r.get("name_text") or "", "value": _shown(r.get("value_text"), r.get("unit_text")),
               "unit": r.get("unit_text") or "", "ref": r.get("ref_text") or "", "code": r.get("code") or ""}
    ucum = r.get("unit_ucum") or ""
    if su is None or ucum == su.ucum or not (ucum or printed["unit"]):
        return {"value": printed["value"], "unit": su.label if su else printed["unit"], "ref": printed["ref"],
                "printed": printed}
    line = _ratio(ucum, r.get("code") or "", r.get("code_system") or "", su)
    value = number(r.get("value_num"))
    if line is None or value is None:
        return {"value": printed["value"], "unit": printed["unit"], "ref": printed["ref"], "printed": printed,
                "unit_differs": True}
    stored = bool(su.from_storage) and ucum == su.from_storage
    return {"value": _text(r.get("comparator")) + _like(_convert(line, value), printed["value"], stored=stored),
            "unit": su.label, "ref": _range_in(r, line), "printed": printed, "converted": True}


def _ratio(unit: str, code: str, code_system: str, su: SeriesUnit) -> tuple[int, int, float] | None:
    """The line taking a number in `unit` to the series' unit: the one every
    statistic used (`su.ratios`), or, for a unit no numeric reading of the
    series is printed in (a reference range's), the same arithmetic with the
    bound's own code. None when the unit does not convert."""
    found = su.ratios.get(unit)
    if found is None and unit:
        found = _line(unit, su.ucum, code if code_system == standardize.LOINC_SYSTEM else "")
    return found


def _range_in(r: dict, line: tuple[int, int, float]) -> str:
    """The printed range, its bounds through `line`, with the bound sign the
    report used. A range that is words ("阴性") stays as printed."""
    text = r.get("ref_text") or ""
    low, high = number(r.get("ref_low")), number(r.get("ref_high"))
    lo = _like(_convert(line, low), text) if low is not None else ""
    hi = _like(_convert(line, high), text) if high is not None else ""
    if lo and hi:
        return f"{lo}-{hi}"
    if hi:
        return ("≤" if re.search(r"≤|<=|＜=", text) else "<") + hi
    if lo:
        return ("≥" if re.search(r"≥|>=|＞=", text) else ">") + lo
    return text


def _ranges_differ(variants: Any, su: SeriesUnit | None) -> bool:
    """Whether more than one DISTINCT (low, high) survives placing every one
    of `variants` in the series' unit. `variants` is `"low|high|unit|code|
    system"` per distinct printed range a series' readings carried over some
    window (`PostgresHealthQuery.ranges_differ`'s SQL), one string per
    reading where the window is a single day (a bucket's).

    The same value can sit inside one report's range and outside another's
    (a different lab, an age or sex cutoff, a unit change), and an average, a
    count-in-range, or a trend that reads one elected day's reading said
    nothing about the other until this existed. A bound whose unit will not
    fold to the series' own is kept apart from every other: not knowing two
    bounds agree is not the same as knowing they do, and (`None`, `None`,
    the value's own printed bounds) is itself one more distinct entry when a
    reading nearby prints a range at all."""
    seen = set()
    for variant in variants or []:
        low_s, high_s, unit, code, system = (str(variant).split("|") + [""] * 5)[:5]
        low, high = number(low_s), number(high_s)
        if low is None and high is None:
            continue
        if su is not None and unit and unit != su.ucum:
            line = _ratio(unit, code, system, su)
            if line is None:
                seen.add(("unconverted", unit, low, high))
                continue
            low = _apply(line, low) if low is not None else None
            high = _apply(line, high) if high is not None else None
        seen.add((round(low, 6) if low is not None else None, round(high, 6) if high is not None else None))
    return len(seen) > 1


_FIRST_NUMBER = re.compile(r"\d+(?:\.\d+)?")


def _figures(printed: str, *, stored: bool = False) -> int:
    """The significant figures a number converted from `printed` is written
    with: as many as the first number in it has, three at least, and never
    fewer whole digits than it has: 212 mg/dL is 5.48 mmol/L, 4.90 mmol/L is
    189 mg/dL, and a printed "100.0" keeps its decimal. `_PRINTED_FIGURES` is
    the same rule in SQL.

    `stored`: `printed` is a device's storage number, not a person's print,
    so its zeros are scale, not precision: 25200000 ms (or "25200000.0", a
    float written out) is 7.00 h, not 7.0000000 h, and no value shows more
    than `query.SHOWN_DIGITS`. Applying that to every conversion dropped a
    real digit from a range printed "70.0-100.0" (review of #298)."""
    found = _FIRST_NUMBER.search(printed or "")
    raw = found.group() if found else ""
    if stored:
        if raw.endswith(".0"):
            raw = raw[:-2]
        sig = raw.replace(".", "").lstrip("0") if "." in raw else raw.strip("0")
        return min(query.SHOWN_DIGITS, max(3, len(sig)))
    return max(3, len(raw.replace(".", "").lstrip("0")))


#: Room for a fraction's terms and a 12-decimal result.
_EXACT = Context(prec=60)


def _decimal(value: float | Decimal) -> Decimal:
    """`value` as the decimal it was written as: 69.2, not the binary
    69.2000000000000028..."""
    return value if isinstance(value, Decimal) else Decimal(repr(float(value)))


def _convert(line: tuple[int, int, float], value: float | Decimal) -> Decimal:
    """`value` through `line` in decimal arithmetic, as `_VALUE_STD` applies
    it in `numeric`."""
    return _EXACT.add(_EXACT.divide(_EXACT.multiply(_decimal(value), Decimal(line[0])), Decimal(line[1])),
                      _decimal(line[2]))


def _rounded(value: Decimal, figures: int) -> Decimal:
    """`value` to `figures` significant figures, never more than twelve
    decimals, a half away from zero: what SQL's `round(numeric)` does, so a
    raw row and every statistic over it write one number."""
    decimals = min(12, max(0, figures - 1 - value.adjusted()))
    return value.quantize(Decimal(1).scaleb(-decimals), rounding=ROUND_HALF_UP, context=_EXACT)


def _like(value: float | Decimal, printed: str, *, stored: bool = False) -> str:
    """`value` written with the figures `printed` carries (`_figures`)."""
    if value == 0 or not math.isfinite(value):
        return f"{value:g}"
    return format(_rounded(_decimal(value), _figures(printed, stored=stored)), "f")


def _record_row(r: dict, su: SeriesUnit | None = None) -> dict:
    """One row of the records list: a reading row's fields (the same names the
    Indicators table and the tools read), plus what kind of entry it is, where
    it came from, `created_at`, the start of its current visible period, and
    the stored instants and parsed number that the developer API's
    `GET /api/data` answers with.

    An entry that is not a measurement carries no value and no unit, never a
    made-up one; what the person wrote is `text`."""
    row = _reading_row(r, su)
    row.pop("total", None)
    kind = r.get("kind") or KIND_MEASUREMENT
    # A record is the read-back of what was written: it keeps the code it was
    # coded with and the name it was printed under, where a query names the
    # series one way.
    row.pop("label", None)
    row.update(_identity(_as_series(r, su) if row.get("converted") else r))
    row.update({
        "name": r.get("name_text") or "",
        "kind": kind,
        "source_kind": r.get("source_kind") or "",
        "created_at": _iso(r.get("period_start")),
        "observed_start": _iso(r.get("observed_start")),
        "observed_end": _iso(r.get("observed_end")),
        "value_num": r.get("value_num"),
        "unit_ucum": r.get("unit_ucum") or "",
    })
    if "comment" in r:
        row["comment"] = _text(r["comment"])
    if kind != KIND_MEASUREMENT:
        row.update({"value": "", "unit": "", "ref": "", "value_num": None, "unit_ucum": "", "value_canonical": None,
                    "unit_canonical": ""})
        for key in ("printed", "converted", "unit_differs"):
            row.pop(key, None)
        row["text"] = _text(r.get("note")) or _text(r.get("value_text"))
    return row


def _iso(value: object) -> str:
    return value.isoformat() if isinstance(value, datetime) else _text(value)


__all__ = [
    "CATALOG_MAX",
    "MAX_KEYWORD_NAMES",
    "PostgresHealthQuery",
    "RECORDS_PAGE_MAX",
    "RECORD_EXPORT_COLUMNS",
    "SeriesUnit",
    "export_row",
    "REPORTED_KINDS",
    "REST_CATALOG_MAX",
    "REST_ROW_MAX",
]
