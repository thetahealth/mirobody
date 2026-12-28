"""`query_health_indicators`: the one tool for a person's readings.

The model sees ONE readings tool, and it has one JSON schema
(`query.TOOL_SCHEMA`) whether it arrives over MCP or in a chat turn. It
replaced a search tool paired with a read tool: the pair forced every client
to spend a model call discovering names before it could ask for numbers, and
it let the two halves disagree about what a window meant. Medications are a
different data class with a different grammar and their own tool
(`medications_service.py`); genetics likewise.

What the person reported (a symptom felt, a diagnosis given, a note on their
day) is read here too. It is the same table, the same series and the same
window, coded on ICPC-3 where a reading is coded on LOINC (a note is never
coded), so a second tool would only repeat
this one and make "was my blood pressure up on the days I had headaches" two
calls. Such rows carry `provenance="reported"` and render as their own table.

Three things make the flat schema safe:

* **no mode switch and no combination that is refused**: `view` is one enum
  (`query.validate_request`), and a row filter (`value_min`/`value_max`,
  `flagged_only`) on a view it does not reach is answered and said;
* **a dispatch table**: `view` maps to exactly one `HealthQuery` method
  (`query.DISPATCH`);
* **an envelope**: the model reads rendered text, but everything a *program*
  needs (did it work, is a retry pointless, how much was cut, where each number
  came from) travels beside it in a `tools.Envelope`. Governance reads the
  envelope, never the text, because a harness may truncate or evict text.

## Two renderings, one query

`render_compact` is what the model gets: pipe-delimited tables with constant
columns hoisted into one `(constants: unit=mmol/L)` line, because a third-party
MCP client pays per token for the unit repeated on 200 rows. `render_rest` is
what a browser gets: arrays of objects it can sort and paginate. Both are
generic over an envelope, so the medications and genetics tools render through
them too: each says which columns its rows have (`columns`), or lets the
readings shapes be derived.

## It never raises

The `eval` REPL can call this tool directly (PTC), and a PTC call bypasses the
tool middleware entirely: there is nothing above it to contain a fault. So
every path returns an envelope, including the ones that failed.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta
from typing import Any

from mirobody.kernel import metrics, query, series, tools
from mirobody.kernel.ops import is_driver_exception
from ._authz import refused
from ._base import CITATION_SESSION, RecordTool
from ._render import RID_NOTE, awaited, envelope_meta, render_compact

logger = logging.getLogger(__name__)

#: The span a window covers when only ONE end is named. Three months: two lab
#: cycles and a season of wearable data.
DEFAULT_HOURS = 24 * 90
#: The longest window one call may cover. A wider request is clamped to its
#: most recent part and says so, rather than being refused or silently served.
MAX_HOURS = 24 * 366 * 5


#: Said on every readings answer, because a model that does not hear it draws
#: the opposite conclusion: an empty result is "not on file", never "not true".
_ABSENCE_NOTE = "no data for an indicator means it was never recorded, not that the condition is absent"

#: Said when the answer holds what the person reported.
_WORDS_NOTE = (
    "in the reported table, name is the person's own words and is the record; system/code are ICPC-3's "
    "classification of them, empty where the vocabulary could not place the words"
)
_SELF_DIAGNOSED_NOTE = "a condition entry is what the person reports being diagnosed with, not a clinical record"

#: A reading's modality when extraction wrote a value the document's text
#: does not print (`collect.observations.MODALITY_UNVERIFIED`).
_UNVERIFIED = "llm-unverified"

#: Said of a finding whose text the document does not print word for word
#: (`collect.observations.CHECK_VERBATIM`, #405). Its text is still the
#: report's finding as the extraction rendered it, so it is not called
#: unverified; it is only not to be quoted as the report's own words.
_TRANSCRIBED_NOTE = (
    "rows marked transcribed=yes are the extraction's rendering of the report's text, not its printed words: "
    "give their meaning as a summary of the report and do not quote them as what the report says: "
)


#: Said on a day, week or month view: each of those reads one value per day
#: (`collect/query.py::_DAY_AUTHORITY_CTE`), while `stats` counts every
#: reading of a day nothing elected. Unsaid, the two disagree with no
#: visible reason: a month of home blood pressures averaged 106.0 in
#: `view="month"` against 111.0 over all its readings (2026-10-06).
_DAY_VALUE_NOTE = (
    "each day counts once here, as its elected value or else its last reading; "
    "view=stats counts every reading of such a day"
)

#: Said on every `flagged_only` answer. An indicator missing from it reads as
#: in range, and that is not known of one whose report printed no range: a
#: device's readings, or a CSV without the column.
_FLAG_NOTE = (
    "flagged_only lists only the {rows} with a flag: outside the reference range printed with it, or marked "
    "abnormal by the report where there is no number to compare. An indicator that is not listed may be within "
    "its range or may have been recorded with no range at all, so do not call it normal from this answer"
)

#: Said of the readings a series' unit cannot reach. Every other reading
#: reaches the model in that one unit, and what the report printed never does:
#: handed 212 mg/dL beside 4.90 mmol/L, or min..max in mol/L, MiniCPM5-2B told
#: the person three times that their two cholesterol results could not be
#: compared (#271).
_UNIT_DIFFERS_NOTE = (
    "{names}: {count} reading(s) are in a unit that does not convert to the rest of the series; "
    "they are listed with their own unit and left out of every statistic"
)


class HealthIndicatorsService(RecordTool):
    """The tool body.

    `__tools__` is the whole published surface. `envelope` is public because
    the REST route and the chat adapter both need the envelope rather than a
    rendering, and `load_tools_from_class` would otherwise publish it as a
    second, undocumented MCP tool, which is exactly what it did until this
    list existed.
    """

    #: The ONE method that is a tool. See `mcp/tool.py::_declared_tool_names`.
    __tools__ = (query.TOOL_NAME,)
    TOOL_NAME = query.TOOL_NAME

    #: Published verbatim as the MCP `inputSchema` and as the chat tool's
    #: `args_schema`, so the two surfaces cannot drift. See `mcp/tool.py`.
    input_schema = query.TOOL_SCHEMA

    def __init__(self, health_query: Any = None, *, now: Any = None, catalog_cap: int | None = None,
                 row_cap: int = query.ROW_CAP, bucket_cap: int = query.BUCKET_CAP,
                 outside_note: bool = True) -> None:
        self._health_query = health_query
        self._now = now  # injected in tests; production reads the clock
        # A browser's catalogue and reading list are tables it scrolls, not a
        # model's context window. `None` leaves the model-facing catalogue cap.
        self._catalog_cap = catalog_cap
        self._row_cap = row_cap
        self._bucket_cap = bucket_cap
        # The note costs one more read of the answered series on every dated
        # call, and is written for a model; a caller that renders no notes
        # turns it off.
        self._outside_note = outside_note

    def _query(self) -> Any:
        if self._health_query is None:
            from mirobody.collect import PostgresHealthQuery
            self._health_query = PostgresHealthQuery()
        return self._health_query

    # No `Args:` in the docstring: the loader would lay a second, drifting copy of
    # the parameters over `input_schema` (query.TOOL_SCHEMA, published verbatim).
    # The docstring is what the model reads, so maintainer notes go here.
    async def query_health_indicators(self, user_info: dict[str, Any], **args: Any) -> dict[str, Any]:
        """
        Read this person's health record over time: readings (labs, vitals,
        wearable metrics: anything with a value and a time) and what they
        reported (symptoms they felt, diagnoses they were given, coded on
        ICPC-3; notes on their day, such as a meal, never coded; all in their
        own words).

        USE IT when the question is about their own data: "how has my LDL
        moved", "average resting heart rate this month", "how often do I get
        headaches", "was my blood pressure up on the days I had headaches".
        "Which of my results are out of range" is ONE call with no names:
        `view="latest", flagged_only=true`.
        Otherwise, with no `keywords`/`indicators` it returns the CATALOGUE of
        what this person actually has, reported entries first, which is the
        right first call when you do not know the names. Ask for the shape you need:
        `view="stats"` for totals, a baseline or how often, `view="day"` for
        a chart or dated reported entries, `view="hour"` for a chart that also
        says WHEN the hour's minimum/maximum happened (`min_at`/`max_at`),
        `view="trend"` for numeric direction and shape, `view="latest"` for
        "what is it now". A partial trend covers only the displayed source
        days; narrow the window for a complete result.

        A reading's `ref` is the reference range its own report printed, and
        `flag` already judges the reading against it (high/low; blank when it
        is within the range or no range was printed): no need to open the
        original file for a range or to compare again.

        DO NOT use it for medications (`query_medications`) or for general
        medical knowledge, such as typical reference values. Do not call it
        twice with the same arguments: the second call returns the same rows
        and costs another round trip.

        Returns:
            A compact table plus a `meta` block saying which window was read,
            in which time zone, in which view, how many rows came back and
            whether they were cut. `truncated` means narrow the window or ask
            for `view="stats"` (or a coarser view); for `view="minute"` or
            `view="hour"`, `start`/`end` also take a local date-time
            (`YYYY-MM-DDTHH:MM`) to narrow within a day, and a cut answer's
            own note names the one to use. No dates means the whole
            record. Caps: 50 raw rows and 92 minute…month points per
            indicator (the newest), 400 daily inputs per trend, 200 catalogue names.

        Notes for LLMs:
            - No data for an indicator means it was never recorded. It does NOT
              mean the person does not have the condition. Say so rather than
              concluding they are healthy.
            - In the reported table, quote the person's words (`name`). The
              ICPC-3 name classifies them; an entry without a code is still
              their report. A condition there is self-reported, not confirmed.
        """
        envelope = await self.envelope(user_info, **args)
        return {"result": render_compact(envelope), **envelope_meta(envelope)}


    # --- the run ------------------------------------------------------------

    async def _run(self, caller_id: str, args: Mapping[str, Any]) -> tools.Envelope:
        problems = query.validate_request(args)
        if problems:
            return refused(problems)
        request = query.parse_request(args)
        hq = self._query()
        subject_id = caller_id
        tz = await awaited(hq.tz(subject_id)) or "UTC"
        await awaited(hq.on_read(subject_id))

        # No dates named means the whole record, not "the last ninety days":
        # "how has my LDL moved" is a question about a life, and a default
        # window would answer it about a season while REPORTING the season as
        # if the rows had come from it.
        window = query.resolve_window(
            tz, start=request.start, end=request.end, hours=DEFAULT_HOURS, now=self._clock(), max_hours=MAX_HOURS
        )
        method = request.method
        rows = await self._dispatch(hq, method, subject_id, request, window)

        # No flagged reading is an answer, not a selection that matched
        # nothing: what was read says so. Empty as well, the window or the
        # terms hold no reading at all, and the two cases below say which.
        unflagged: Sequence[Mapping[str, Any]] = ()
        if not rows and request.flagged:
            unflagged = await self._dispatch(
                hq, "catalog" if request.selection.kind == "catalog" else "stats", subject_id, request, window)

        # An empty answer to a named window has two causes: the selection
        # matched no series, or it matched series with nothing in the window.
        # Both used to fall back to the catalogue under "no indicator matched
        # those terms", and asked how many days last week had little deep
        # sleep, a local 2B answered that the record had no deep sleep while
        # it held months of it (PHIA's objective set, 11% of its failures).
        # The whole record's stats tell the two apart.
        elsewhere: Sequence[Mapping[str, Any]] = ()
        if not rows and not unflagged and method != "catalog" and (request.start or request.end):
            elsewhere = await awaited(hq.stats(subject_id, request.selection, query.Window(0, 0, tz)))

        # Nothing matched a selection the caller DID give: answer with what the
        # person actually has rather than with an empty table. The alternative
        # costs a model call to learn the names, every time.
        fell_back = False
        if not rows and not unflagged and not elsewhere and method != "catalog":
            if request.selection.kind == "catalog":
                # The whole record was asked for, so the window is what held
                # nothing, and its catalogue is empty too.
                rows = await awaited(hq.catalog(subject_id, None))
            else:
                rows = await self._dispatch(hq, "catalog", subject_id, request, window)
            method, fell_back = "catalog", True

        rows = query.presentable(rows)
        if method != "catalog" and CITATION_SESSION.get():
            rows = await _with_rids(CITATION_SESSION.get(), subject_id, method, request, window, rows)

        outside = ""
        if self._outside_note and method != "catalog" and (request.start or request.end):
            outside = _outside_note(rows, window)
        rows = [{k: v for k, v in row.items() if k != "record_days"} for row in rows]
        return _envelope_for(method, request, window, rows, fell_back=fell_back, bucket_cap=self._bucket_cap,
                             row_cap=self._row_cap, outside=outside, elsewhere=elsewhere, unflagged=unflagged)

    async def _dispatch(
        self, hq: Any, method: str, subject_id: str, request: query.QueryRequest, window: query.Window
    ) -> Sequence[Mapping[str, Any]]:
        """`query.DISPATCH` already chose the method; this only calls it.

        The catalogue takes the window as `None` when the caller named no
        dates, because "everything I have" is a different question from
        "everything I have in the last 90 days" and the default window would
        quietly turn the first into the second.
        """
        sel = request.selection
        dated = bool(request.start or request.end)
        if method == "catalog":
            cap = {"cap": self._catalog_cap} if self._catalog_cap else {}
            return await awaited(hq.catalog(subject_id, window if dated else None, **cap))
        # Passed only when asked, so a store written before the filter existed
        # still answers a call without one.
        flagged = {"flagged_only": True} if request.flagged else {}
        if method == "readings":
            return await awaited(hq.readings(subject_id, sel, window, limit=self._row_cap, **flagged))
        if method == "buckets":
            return await awaited(hq.buckets(subject_id, sel, window, resolution=request.view, limit=self._bucket_cap))
        if method == "trend":
            daily = await awaited(hq.buckets(subject_id, sel, window, resolution="day", limit=400))
            rows = query.trend_rows(daily)
            # `trend_rows` is pure (kernel layer, no database): the marker a
            # trend's own several elected days need is merged in here, by
            # series id, the same one `stats()` computes for its own rows
            # (`PostgresHealthQuery.ranges_differ`).
            differs = await awaited(hq.ranges_differ(subject_id, _series_of(rows), window))
            record = {str(r.get("series") or ""): r["record_days"] for r in daily if r.get("record_days")}
            for row in rows:
                sid = str(row.get("series") or "")
                row["ranges_differ"] = differs.get(sid, False)
                if sid in record:
                    row["record_days"] = record[sid]
            return rows
        if method == "stats":
            if not request.banded:
                return await awaited(hq.stats(subject_id, sel, window))
            rows = await awaited(hq.stats(subject_id, sel, window, value_min=request.value_min,
                                          value_max=request.value_max))
            return [_unbanded(r) if _in_pieces(r) else r for r in rows]
        if method == "latest":
            return await awaited(hq.latest(subject_id, sel, window, **flagged))
        raise ValueError(f"no leaf for method {method!r}")


async def _with_rids(session_id: str, subject_id: str, method: str, request: query.QueryRequest,
                     window: query.Window, rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The rows with the rid each is cited by in this conversation. A reading
    is its observation; an aggregate is what it was computed over. A row with
    neither (no id) is left without one rather than given a rid nothing backs."""
    from mirobody.collect import aggregate_definition, aggregate_key, mint_rids, reading_key

    keyed: list[tuple[dict[str, Any], str, dict[str, Any] | None]] = []
    for row in rows:
        row = dict(row)
        if method in ("readings", "latest"):
            key, detail = (reading_key(row["row_id"]), None) if row.get("row_id") is not None else ("", None)
        else:
            detail = aggregate_definition(method, request.view, row, window.start, window.end)
            key = aggregate_key(detail) if detail.get("series") else ""
        keyed.append((row, key, detail))
    try:
        rids = await mint_rids(session_id, subject_id, [(k, d) for _, k, d in keyed if k])
    except Exception as e:
        # Uncitable rows are still the answer; a failed mint must not cost it.
        logger.error("citation ids not minted: error_type=%s", type(e).__name__, exc_info=not is_driver_exception(e))
        rids = {}
    for row, key, _ in keyed:
        if key in rids:
            row["rid"] = rids[key]
    return [row for row, _, _ in keyed]


# --- envelope and renderings (pure) -----------------------------------------



def _envelope_for(
    method: str,
    request: query.QueryRequest,
    window: query.Window,
    rows: Sequence[Mapping[str, Any]],
    *,
    fell_back: bool = False,
    bucket_cap: int = query.BUCKET_CAP,
    row_cap: int = query.ROW_CAP,
    outside: str = "",
    elsewhere: Sequence[Mapping[str, Any]] = (),
    unflagged: Sequence[Mapping[str, Any]] = (),
) -> tools.Envelope:
    """The tool's answer: the rows, what they cover, what a reader must know
    to read them right, and what to ask next."""
    rows = list(rows)
    dated = bool(request.start or request.end)
    total = max((int(r.get("total") or 0) for r in rows), default=0)
    # A catalogue row's `total` is the catalogue's size, not its series' row
    # count: read per indicator, every complete catalogue of two was "cut".
    truncated = (any(r.get("input_truncated") for r in rows) if method == "trend" else
                 bool(total and total > len(rows)) or (method != "catalog" and bool(_cut_indicators(rows))))
    unavailable = method == "trend" and any(
        r.get("direction") in {"unsupported", "insufficient", "incomparable"} or r.get("missing_numeric_days")
        for r in rows
    )
    semantics = _semantics(rows)
    cut = ""
    if truncated and method == "buckets":
        cut = _cut_note(request.view, rows, bucket_cap)
    elif truncated and method == "readings":
        cut = _raw_cut_note(rows, row_cap, flagged=request.flagged)
    elif truncated and method == "trend":
        cut = _trend_cut_note(rows)
    meta = tools.Meta(
        window=(window.start, window.end) if dated else ("", ""),
        tz=window.tz,
        window_semantics=semantics,
        view="" if method == "catalog" else request.view,
        row_count=len(rows),
        truncated=truncated,
        cut=cut,
        catalog_total=total if method == "catalog" else 0,
    )
    # A note names a series as the table does (`query.shown_names`).
    names = query.shown_names(rows)
    assumptions = [
        *_coverage_notes(window, rows, dated=dated, outside=outside, elsewhere=elsewhere, fell_back=fell_back,
                         named=request.selection.kind != "catalog"),
        *(_flag_notes(request, window, unflagged, dated=dated) if request.flagged and method != "catalog" else ()),
        *(_trend_notes(rows, names, unavailable) if method == "trend" and rows else ()),
        *_reading_notes(method, request, rows, names),
        *_record_notes(rows, names, semantics, absence=not elsewhere and not (request.flagged and method != "catalog")),
    ]
    status = tools.STATUS_PARTIAL if truncated or unavailable else tools.STATUS_OK
    return tools.Envelope(
        status,
        data=rows,
        meta=meta,
        provenance={str(r.get("indicator") or ""): str(r.get("provenance") or "measured") for r in rows},
        assumptions=tuple(assumptions),
        next_steps=_next_steps(method, rows, elsewhere or unflagged, truncated=truncated, unavailable=unavailable,
                               flagged=request.flagged),
    )


def _coverage_notes(window: query.Window, rows: Sequence[Mapping[str, Any]], *, dated: bool, outside: str,
                    elsewhere: Sequence[Mapping[str, Any]], fell_back: bool, named: bool) -> list[str]:
    """What the answer covers: the window as it was read, indicators outside
    it or elsewhere in the record, and the whole record when nothing matched."""
    notes: list[str] = []
    if dated and window.note:
        notes.append(window.note)
    if outside:
        notes.append(outside)
    if elsewhere:
        notes.append(_elsewhere_note(elsewhere, window))
    if fell_back:
        missed = ("no indicator matched those terms" if named else
                  "nothing was recorded between {} and {}".format(*_window_bounds(window)) if dated else
                  "nothing is recorded")
        notes.append(f"{missed}; this is what this person has on file")
        # A window outside the record answers nothing, and the model used today's date for a
        # record that ended months ago: one note with the real span saves that round trip.
        if dated:
            notes.extend(_span_note(window, rows))
    return notes


def _flag_notes(request: query.QueryRequest, window: query.Window, unflagged: Sequence[Mapping[str, Any]], *,
                dated: bool) -> list[str]:
    """What a `flagged_only` answer lists and, when it lists nothing, the
    readings it looked at: an empty table alone read as nothing on file."""
    kept = "most recent readings" if request.method == "latest" else "readings"
    notes = [_FLAG_NOTE.format(rows=kept)]
    if not unflagged:
        return notes
    if request.selection.kind == "catalog":
        reported = sum(1 for r in unflagged if r.get("provenance") == tools.PROVENANCE_REPORTED)
        total = max(int(r.get("total") or 0) for r in unflagged) or len(unflagged)
        read = f"the {total - reported} measured indicator(s) on file"
    else:
        names = query.shown_names(unflagged)
        read = "; ".join(f"{query.shown_name(r, names)} ({r.get('count')} from {r.get('first_date')} to {r.get('last_date')})"
                         for r in unflagged)
    if not dated:
        return [f"0 {kept} have a flag among {read}", *notes]
    bounds = _window_bounds(window)
    span = "between {} and {}".format(*bounds)
    if bounds != _window_days(window):
        # `unflagged` counts whole days (`_window_clause`), so its readings are
        # not all inside a window that has clock times, and one of the others
        # may have a flag.
        note = (f"0 {kept} have a flag {span}. At any time on those days the record holds {read}; a reading outside "
                "those hours was not checked for a flag")
        return [note, *notes]
    return [f"0 {kept} have a flag among {read} {span}", *notes]


def _span_note(window: query.Window, rows: Sequence[Mapping[str, Any]]) -> list[str]:
    spans = [(str(r.get("first_date") or ""), str(r.get("last_date") or "")) for r in rows]
    firsts = [first for first, _ in spans if first]
    lasts = [last for _, last in spans if last]
    if not (firsts and lasts):
        return []
    first, last = min(firsts), max(lasts)
    if window.start and str(window.start)[:10] > last:
        return [(f"this person's records span {first} .. {last}; the window named starts after the last "
                 f"record, so ask again ending at or before {last}")]
    if window.end and str(window.end)[:10] < first:
        return [(f"this person's records span {first} .. {last}; the window named ends before the first "
                 f"record, so ask again starting at or after {first}")]
    return [f"this person's records span {first} .. {last}"]


def _trend_notes(rows: Sequence[Mapping[str, Any]], names: Mapping[Any, str], unavailable: bool) -> list[str]:
    """Each trend in a sentence, and how a trend is computed."""
    summaries = []
    for row in rows[:4]:
        description = f"{query.shown_name(row, names)}: direction={row.get('direction')}, shape={row.get('shape')}"
        if row.get("pct_change_from_start") is not None:
            description += f" ({row['pct_change_from_start']}% change from the start, {row.get('n')} numeric days)"
        else:
            description += f" ({row.get('n')} numeric days; change from the start unavailable)"
        summaries.append(description)
    notes = [
        "trend: " + "; ".join(summaries),
        ("trend compares the first and last thirds of numeric observed days; "
         "pct_change_from_start is the change from the first third's mean, left out when it "
         "is zero; direction's own 2% threshold uses mean absolute magnitude instead and is "
         "descriptive, not a clinical threshold"),
        _DAY_VALUE_NOTE,
    ]
    if unavailable:
        notes.append("some series cannot supply a complete numeric trend; inspect each row's reason; "
                     "view=day shows dated values or reported entries, and view=stats summarizes the record")
    return notes


def _reading_notes(method: str, request: query.QueryRequest, rows: Sequence[Mapping[str, Any]],
                   names: Mapping[Any, str]) -> list[str]:
    """How the rows were read: a view, a band or a flag filter that was not
    applied, values kept in another unit, and what one day's value is."""
    notes: list[str] = []
    if method == "catalog" and request.view_unapplied:
        notes.append(
            f"view={request.view} was not applied: with no keywords or indicators the answer is this catalogue; "
            f"call again with indicators copied from it and view={request.view}"
        )
    apart: dict[str, int] = {}
    for r in rows:
        count = int(r.get("unconverted") or 0) if method == "stats" else int(bool(r.get("unit_differs")))
        if count:
            name = query.shown_name(r, names)
            apart[name] = apart.get(name, 0) + count
    if apart:
        notes.append(_UNIT_DIFFERS_NOTE.format(names=", ".join(sorted(apart)), count=sum(apart.values())))
    if method == "stats" and request.banded:
        notes.extend(_band_notes(request, rows))
    elif request.band_unapplied and method != "catalog":
        notes.append(
            f"value_min/value_max were not applied: view={request.view} returns readings as they are; "
            "view=stats counts them (count_in_range, days_in_range)")
    if request.flag_unapplied:
        notes.append(
            f"flagged_only was not applied: view={request.view} combines readings, which can each have a range of "
            "their own; view=latest and view=raw keep the flagged ones")
    if method == "buckets" and request.view in ("day", "week", "month"):
        notes.append(_DAY_VALUE_NOTE)
    return notes


def _record_notes(rows: Sequence[Mapping[str, Any]], names: Mapping[Any, str], semantics: str, *,
                  absence: bool) -> list[str]:
    """What the record says about its own rows: days padded, what an absence
    means, how to cite, and readings not verified, transcribed or told."""
    notes: list[str] = []
    if semantics == query.SEMANTICS_DATE_PADDED:
        notes.append("some rows predate the stored local day; their window is padded a day each way")
    if absence:
        # "never recorded" is false of a series the record holds elsewhere,
        # and of one a `flagged_only` answer leaves out.
        notes.append(_ABSENCE_NOTE)
    if any(r.get("rid") for r in rows):
        notes.append(RID_NOTE)
    unverified = sorted({query.shown_name(r, names) for r in rows
                         if r.get("modality") == _UNVERIFIED or r.get("unverified")} - {""})
    if unverified:
        notes.append("some source readings for these indicators are not verified against the document's text; "
                     "check the file before relying on them: "
                     + ", ".join(unverified))
    transcribed = sorted({query.shown_name(r, names) for r in rows if r.get("verbatim") is False} - {""})
    if transcribed:
        notes.append(_TRANSCRIBED_NOTE + ", ".join(transcribed))
    reported = [r for r in rows if r.get("provenance") == tools.PROVENANCE_REPORTED]
    if reported:
        notes.append(_WORDS_NOTE)
    if any(r.get("kind") == "condition" for r in reported):
        notes.append(_SELF_DIAGNOSED_NOTE)
    return notes


def _next_steps(method: str, rows: Sequence[Mapping[str, Any]], held: Sequence[Mapping[str, Any]], *,
                truncated: bool, unavailable: bool, flagged: bool = False) -> tuple[str, ...]:
    """What to do next, and never something the next call would refuse or
    answer the same way: stats with no names is this catalogue again, so
    "ask for stats" is not advice there, nor on a cut `flagged_only` answer,
    whose filter stats does not take. `held` is what an empty answer says the
    record holds instead."""
    steps: list[str] = []
    if method == "catalog":
        steps.append(tools.NEXT_USE_INDICATORS)
        if truncated:
            steps.append(tools.NEXT_NARROW_WINDOW)
    elif not rows and not held:
        steps.append(tools.NEXT_PICK_FROM_CATALOG)
    elif truncated:
        steps.extend((tools.NEXT_NARROW_WINDOW,) if flagged else (tools.NEXT_NARROW_WINDOW, tools.NEXT_VIEW_STATS))
    if unavailable:
        steps.append(tools.NEXT_VIEW_STATS)
    return tuple(dict.fromkeys(steps))


#: Said in every cut notice: what a model concluded without it. MiniCPM5-2B,
#: handed the latest 92 days of a March-to-August window with the cut said
#: last, among the notes after the table, answered that March and April had
#: no data (benchmarks/local_models small-v2, 2026-10-07).
_NOT_MISSING = "exists and is not shown here; it is not missing"


def _trend_cut_note(rows: Sequence[Mapping[str, Any]]) -> str:
    names = query.shown_names(rows)
    spans = [f"{query.shown_name(r, names)}: newest {r.get('source_days')} of {r.get('total_days')} recorded days, "
             f"{r.get('first_date')} to {r.get('last_date')}" for r in rows if r.get("input_truncated")]
    return ("Only part of the data was used for the trend: " + "; ".join(spans)
            + f". Earlier data {_NOT_MISSING}. Narrow the window before describing its whole-period trend.")


def _cut_note(view: str, rows: Sequence[Mapping[str, Any]], cap: int) -> str:
    """What a cut bucket answer shows, in plain words, and the calls that show
    the rest: a coarser view, or the window that ends where this one starts.
    The span is stated because the window line still reads "all recorded
    data": MiniCPM5-2B, handed a year of days for "the past three months",
    answered with October to December, months the record does not have
    (2026-09-30, docs/local-models-roadmap.md).

    For `minute`/`hour` (two of three `query.SUBDAY_VIEWS`; `raw` is the
    third, `_raw_cut_note` below) the day before the first point shown is
    still THAT SAME DAY: a wearable sampling about once a minute has ~1,400
    points a day, so `view="minute"` could only ever show the newest
    `BUCKET_CAP`, and sending the model to the previous day skipped the
    rest of the one it just asked about (#303). Those two name a local
    date-time `end` one minute before it instead; day and coarser keep the
    day before, which already reaches everything the bucket could not show."""
    cut = _cut_indicators(rows)
    periods = sorted(str(r.get("period") or "") for r in rows if r.get("period") and str(r.get("indicator") or "") in cut)
    at = query.BUCKETS.index(view) if view in query.BUCKETS else -1
    coarser = query.BUCKETS[at + 1] if 0 <= at < len(query.BUCKETS) - 1 else ""
    ways = [f"view={coarser}"] if coarser else []
    if periods:
        before = _minute_before(periods[0]) if view in query.SUBDAY_VIEWS else _day_before(periods[0])
        if before:
            ways.append(f"end={before}")
    span = f", {periods[0]} to {periods[-1]}" if periods else ""
    rest = f" For it, call again with {' or with '.join(ways)}." if ways else ""
    return f"Only part of the data is shown: the latest {cap} {view} points per indicator{span}. Earlier data {_NOT_MISSING}.{rest}"


def _raw_cut_note(rows: Sequence[Mapping[str, Any]], cap: int, *, flagged: bool = False) -> str:
    """The same for raw rows, cut at `cap` per indicator, newest first.

    `raw` is the third of `query.SUBDAY_VIEWS` and the schema's DEFAULT: a
    day with ~1,400 per-minute heart-rate readings shows only the newest
    `ROW_CAP` (50), and the day before the oldest one shown is still THAT
    SAME DAY. `end` one minute before it, not the day before, is what
    reaches the rest (#303); `view=day`/`view=stats` answer a different
    question (a value per day, or a summary), not more individual readings.
    With `flagged_only` neither is offered: they would answer over every
    reading, not the flagged ones that were cut."""
    cut = _cut_indicators(rows)
    times = sorted(str(r.get("time") or "") for r in rows if r.get("time") and str(r.get("indicator") or "") in cut)
    ways = [] if flagged else ["view=day", "view=stats"]
    if times and (before := _minute_before(times[0][:16])):
        ways.append(f"end={before}")
    span = f", {times[0][:16]} to {times[-1][:16]}" if times else ""
    rest = f" For it, call again with {' or with '.join(ways)}." if ways else ""
    return (f"Only part of the data is shown: the latest {cap} {'flagged ' if flagged else ''}readings per "
            f"indicator{span}. Older data {_NOT_MISSING}.{rest}")


def _pieces_codes() -> frozenset[str]:
    """The catalogue identities whose every row stores a day in pieces:
    increments (steps), segments (sleep stages) or entries (a meal's
    protein). A code also carried by a daily figure (93831-6 is both a
    night's deep-sleep total and its segments) is not one of them."""
    shapes: dict[str, set[str]] = {}
    for m in metrics.ROWS:
        key = m.loinc if m.loinc and m.confidence == metrics.CONFIDENT else m.name
        shapes.setdefault(key, set()).add(m.state_class)
    pieces = {metrics.STATE_CUMULATIVE, metrics.STATE_INTERVAL, metrics.STATE_SESSION}
    return frozenset(key for key, found in shapes.items() if found <= pieces)


_PIECES = _pieces_codes()


def _in_pieces(row: Mapping[str, Any]) -> bool:
    return str(row.get("code") or "") in _PIECES


def _unbanded(row: Mapping[str, Any]) -> dict[str, Any]:
    """A band compares each stored reading, and a piece is not a day's
    value: 12,000 steps stored as three 4,000-step increments counted no day
    above 10,000. No count is given rather than a wrong one."""
    return {**row, "count_in_range": None, "days_in_range": None}


def _band_notes(request: query.QueryRequest, rows: Sequence[Mapping[str, Any]]) -> list[str]:
    """What a band counted, in which unit, and which rows it could not count."""
    lo, hi = request.value_min, request.value_max
    band = (f"between {lo:.15g} and {hi:.15g}" if lo is not None and hi is not None
            else f"at or above {lo:.15g}" if lo is not None else f"at or below {hi:.15g}")
    notes = [(f"count_in_range is the readings and days_in_range the days with at least one reading {band}, "
              "in each row's unit; count and days are the whole window")]
    names = query.shown_names(rows)
    pieces = sorted({query.shown_name(r, names) for r in rows if _in_pieces(r)} - {""})
    if pieces:
        notes.append("no band was counted for " + ", ".join(pieces) + ": each reading is a piece of a day "
                     "(an increment or a segment), not the day's value; ask the daily series instead, "
                     "such as dailySteps for steps")
    return notes


def _series_of(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    """The series ids `rows` answer, each once, in the order they appear."""
    return [sid for sid in dict.fromkeys(str(r.get("series") or "") for r in rows) if sid]


def _outside_note(rows: Sequence[Mapping[str, Any]], window: query.Window) -> str:
    """One note naming each answered series that has readings before or after
    a window the caller named, from its rows' `record_days`; "" for none.
    It read the whole catalogue for this, which on 300,000 readings was 1.0 s
    of a 1.7 s answer, and which stops at `CATALOG_MAX` names, so a series
    past the 200th was never mentioned (2026-12-28).

    Unsaid, a window reads as the whole story: asked how cholesterol moved, a
    small model read a window holding 2 of 3 readings and answered from those
    (newcomer review M5, 2026-10-07). With one end named the other is the
    default span, so the bounds compared are the ones the rows were read
    from, not the dates the caller wrote."""
    names = query.shown_names(rows)
    first_day, last_day = _window_days(window)
    outside = []
    first_row = {str(r.get("series") or ""): r for r in reversed(rows)}
    for sid in _series_of(rows):
        first, last = first_row[sid].get("record_days") or ("", "")
        beyond = []
        if first and first < first_day:
            beyond.append(f"from {first}")
        if last and last > last_day:
            beyond.append(f"until {last}")
        if beyond:
            outside.append(f"{query.shown_name(first_row[sid], names)} ({', '.join(beyond)})")
    if not outside:
        return ""
    return (f"this window ({first_day}..{last_day}) leaves out readings of " + "; ".join(outside)
            + "; call again with a wider start or end to include them")


def _window_days(window: query.Window) -> tuple[str, str]:
    """The first and last local day a resolved window covers. With one end
    named the other is the default span, so these are the days the rows were
    read from, not the dates the caller wrote."""
    zone = series.zone(window.tz)
    first_day = datetime.fromtimestamp(window.start_ms / 1000, zone).date().isoformat()
    last_day = datetime.fromtimestamp((window.end_ms - 1) / 1000, zone).date().isoformat()
    return first_day, last_day


def _window_bounds(window: query.Window) -> tuple[str, str]:
    """`_window_days` as a note prints them: a bound that has a clock time
    (`query.SUBDAY_VIEWS`) keeps it. Printed as days, a glucose of 9.5 at
    08:00 and an empty 10:00 to 11:00 answered "0 readings" for that day."""
    first_day, last_day = _window_days(window)
    return (window.start if len(window.start) == 16 else first_day,
            window.end if len(window.end) == 16 else last_day)


def _elsewhere_note(stats: Sequence[Mapping[str, Any]], window: query.Window) -> str:
    """The answer to a window that holds none of the readings the selection
    matched: zero, and where the readings are, so "none last week" is not
    read as "none ever"."""
    first, last = _window_bounds(window)
    names = query.shown_names(stats)
    held = "; ".join(f"{query.shown_name(r, names)} has {r.get('count')} from {r.get('first_date')} to {r.get('last_date')}"
                     for r in stats)
    return (f"0 readings between {first} and {last}. The record does hold these indicators, all outside "
            f"this window: {held}. The answer for this window is that it has none; to read them, call again "
            "with dates inside those spans")


def _day_before(stamp: str) -> str:
    """The day before the local date that starts `stamp`, or "" for none."""
    try:
        return (date.fromisoformat(stamp[:10]) - timedelta(days=1)).isoformat()
    except ValueError:
        return ""


def _minute_before(period: str) -> str:
    """One minute before `period` ('YYYY-MM-DD HH:MM': a bucket's own, or a
    raw reading's local time truncated to the minute), as a local date-time
    `end` (`query.SUBDAY_VIEWS` accept `YYYY-MM-DDTHH:MM`), or "" for none.
    Always one MINUTE back, not one bucket: an hour bucket's period is its
    own top of hour ('14:00'), and one minute before that ('13:59') is the
    last minute of the PRECEDING hour, exactly where that hour ends. One
    bucket back ('13:00') would itself be a whole hour short of it."""
    try:
        when = datetime.strptime(period, "%Y-%m-%d %H:%M") - timedelta(minutes=1)
    except ValueError:
        return ""
    return when.strftime("%Y-%m-%dT%H:%M")


def _cut_indicators(rows: Sequence[Mapping[str, Any]]) -> set[str]:
    """The indicators whose rows stop short of their `total`."""
    seen: dict[str, int] = {}
    totals: dict[str, int] = {}
    for r in rows:
        name = str(r.get("indicator") or "")
        seen[name] = seen.get(name, 0) + 1
        totals[name] = max(totals.get(name, 0), int(r.get("total") or 0))
    return {n for n in seen if totals.get(n) and totals[n] > seen[n]}


def _semantics(rows: Sequence[Mapping[str, Any]]) -> str:
    """`tz_exact` unless some row had no stored local day.

    Every leaf carries `day_known` for exactly this. Reported rather than
    assumed, because it is the difference between "on the 3rd" and "around the
    3rd": a row that predates `a4_series_data_day_authority.sql` is found by
    padding its naive timestamp a day each way, and a reader that is not told
    so will quote it as an exact date.
    """
    return (
        query.SEMANTICS_TZ_EXACT
        if all(r.get("day_known", True) for r in rows)
        else query.SEMANTICS_DATE_PADDED
    )


#: This module's tool surface: nothing. `envelope` is API for the REST route
#: and the chat adapter, not a tool a model may run.
__tools__: tuple[str, ...] = ()

__all__ = ["DEFAULT_HOURS", "MAX_HOURS", "HealthIndicatorsService"]
