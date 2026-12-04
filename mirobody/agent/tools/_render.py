"""How a tool's envelope reaches its two readers.

`render_compact` is what the model gets: pipe-delimited tables with constant
columns hoisted into one `(constants: unit=mmol/L)` line, because a third-party
MCP client pays per token for the unit repeated on 200 rows. `render_rest` is
what a browser gets: arrays of objects it can sort and paginate.

Both are generic over an envelope, so readings, medications and genetics all
render through them; each tool says which columns its rows have (`columns`), or
lets the readings shapes be derived. A readings result renders what the person
reported as a second table (`_readings_table`), and a result that mixes series
as one block per series when that is shorter (`_blocks`). Underscore-prefixed so the tool loader
never publishes anything in here.
"""

from __future__ import annotations

import inspect
from collections.abc import Mapping, Sequence
from typing import Any

from mirobody.kernel import query, tools

#: The character budget for one rendered result. Past this the tool truncates
#: and tells the model how to ask again: an answer that blows the context
#: window is not an answer.
MAX_RENDER_CHARS = 40_000

#: Repeated with every citable answer: a small model drops standing rules.
RID_NOTE = "cite the rows a number comes from: <statement>…<cite>[r3][r9]</cite></statement>"

#: Columns each method renders, in order. Anything not listed never reaches the
#: model: `row_id` is for the web client's edit button, `file_key` is the handle
#: it opens the document with, `total` and `day_known` are bookkeeping, and
#: `provenance` rides in the envelope.

#: `file` is the document's NAME. Handed `file_key` instead, the model cited
#: "web_uploads/17eaf4f6-….pdf" as the source of a value.

#: `system`/`code` ride on every method that prints a VALUE: withheld, the model
#: filled them in from memory and gave 1558-6, the [Mass/volume] glucose code,
#: for a value it had just printed as 5.4 mmol/L. Both, never one: a
#: device-namespace row carries the indicator's own name in `code`.

#: A measured row is named once (`query.shown_names`): `indicator` reads as the
#: name a person reads, in the request's language (`label`: 低密度脂蛋白胆固醇,
#: `LDL cholesterol, Blood`, 深睡比例), and as LOINC's long name only where a
#: series has no label or shares its label with another in the same answer.
#: A raw row used to carry three names (long name, label, the report's own
#: spelling) for one series. Selecting by the label reaches the series
#: (`collect/query.py`, `_by_names`). `facets` stays out: the code says it.

#: `value`, `unit` and `ref` are in the series' one unit (`collect/query.py`,
#: "Units"). `printed`, what the report printed, name included, stays out, and
#: so does `mixed_units`: a series printed in mg/dL and mmol/L reached the
#: model in both, and the model called its two readings incomparable (#271).

#: `ranges_differ` on `stats`/`trend` (`PostgresHealthQuery.ranges_differ`):
#: more than one DISTINCT printed range among the readings an average, a
#: count-in-range, or a trend's one-elected-day-per-point combines. A value
#: can sit inside one report's range and outside another's for no reason in
#: this person (a different lab's cutoff), and `min`/`max`/`avg` alone never
#: said so; a per-reading `flag` (`readings`/`latest`) already judges each
#: reading against its OWN range and needs no marker.
_COLUMNS: dict[str, tuple[str, ...]] = {
    "catalog": ("indicator", "system", "code", "count", "first_date", "last_date", "reason"),
    "readings": ("indicator", "time", "value", "unit", "ref", "flag", "transcribed", "system", "code", "file"),
    # `min_at`/`max_at` (local HH:MM) ride only on `view="hour"` rows; `compact`
    # drops a column every row leaves empty, so a minute/day/week/month answer
    # never shows it.
    "buckets": ("indicator", "period", "avg", "min", "max", "min_at", "max_at", "n", "unit", "system", "code"),
    "trend": ("indicator", "n", "first_date", "last_date", "first_third_mean", "last_third_mean",
              "delta", "pct_change_from_start", "slope_per_day", "direction", "shape", "min", "max", "unit", "system", "code",
              "source_days", "total_days", "missing_numeric_days", "mixed_units", "ranges_differ", "reason"),
    "stats": ("indicator", "count", "count_in_range", "days", "days_in_range", "min", "max", "avg", "median",
              "stddev", "sum", "first", "first_date", "last", "last_date", "change", "unit", "ranges_differ",
              "system", "code"),
    "latest": ("indicator", "date", "time", "value", "unit", "ref", "flag", "transcribed", "system", "code", "file"),
}

#: The same, for what the person REPORTED: `name` is their words and is the
#: record, `system`/`code` classify it (ICPC-3), `reason` says why an entry is
#: uncoded. No value and no unit, because a symptom has neither. `count` in
#: stats is entries.
_REPORTED_COLUMNS: dict[str, tuple[str, ...]] = {
    "catalog": ("indicator", "name", "kind", "system", "code", "count", "first_date", "last_date", "reason"),
    "readings": ("indicator", "name", "kind", "time", "system", "code", "reason", "note"),
    "buckets": ("indicator", "period", "n", "system", "code"),
    "trend": ("indicator", "n", "first_date", "last_date", "first_third_mean", "last_third_mean",
              "delta", "pct_change_from_start", "slope_per_day", "direction", "shape", "min", "max", "unit", "system", "code",
              "source_days", "total_days", "missing_numeric_days", "mixed_units", "reason"),
    "stats": ("indicator", "count", "first_date", "last_date", "system", "code"),
    "latest": ("indicator", "name", "kind", "date", "time", "system", "code", "reason", "note"),
}

_REPORTED_HEADING = "reported by the person (name = their words; system/code classify them):"


async def awaited(value: Any) -> Any:
    """A port is declared with plain `def` so an in-memory implementation is
    possible; the reference one is async. Accept either rather than forcing a
    choice on every consumer."""
    return await value if inspect.isawaitable(value) else value


def _method_of(first: Mapping[str, Any]) -> str:
    """Which leaf produced a readings result. Derived from the row shape rather
    than passed down, so a renderer can never disagree with its data."""
    if "direction" in first:
        return "trend"
    if "period" in first:
        return "buckets"
    if "avg" in first and "count" in first:
        return "stats"
    if "first_date" in first:
        return "catalog"
    if "time" in first and "total" in first:
        return "readings"
    if "value" in first:
        return "latest"
    return ""


def _blocks(rows: Sequence[Mapping[str, Any]], columns: Sequence[str]) -> str:
    """A result that mixes series as one table per series, when that is shorter.

    ``query.compact`` hoists what is constant across the whole table, but
    ``indicator``, ``unit``, ``ref``, ``system``, ``code`` and ``file`` are
    constant only within a series, so a mixed table repeats them on every row.
    On a paired benchmark (#269: same questions, only the table changes) a
    repeated, task-irrelevant column cost a 2 B model 10 pp (60% to 50%,
    p=0.021). A block per series hoists them once each.

    A block pays only where its series has rows to share it. Applied to every
    series, a catalogue, stats or latest view (one row per series) came out 31%
    to 326% longer in tokens, every value relabelled a constant. So a series
    with one row stays in a table shared with the others like it, and the
    blocks are kept only when shorter than the one table.
    """
    groups: dict[tuple[str, ...], list[Mapping[str, Any]]] = {}
    for row in rows:
        groups.setdefault(query.series_key(row), []).append(row)
    single = query.compact(rows, columns)
    shared = [group[0] for group in groups.values() if len(group) == 1]
    if len(groups) == 1 or len(shared) == len(groups):
        return single
    blocks = [query.compact(group, columns) for group in groups.values() if len(group) > 1]
    if shared:
        blocks.append(query.compact(shared, columns))
    blocked = "\n\n".join(blocks)
    return blocked if len(blocked) < len(single) else single


def _readings_table(rows: Sequence[Mapping[str, Any]]) -> str:
    """A readings result as one table (or a block per series, `_blocks`), and
    what the person reported under its own heading: one table would put a blank value
    beside every symptom and let a self-reported diagnosis read as a result."""
    measured = [r for r in rows if r.get("provenance") != tools.PROVENANCE_REPORTED]
    reported = [r for r in rows if r.get("provenance") == tools.PROVENANCE_REPORTED]
    parts: list[str] = []
    names = query.shown_names(measured)
    # `transcribed` is empty on every row the document prints word for word,
    # so `compact` drops the column from an answer with none (#405).
    measured = [{**r, "indicator": query.shown_name(r, names), "transcribed": "yes" if r.get("verbatim") is False else ""}
                for r in measured]
    for group, columns, heading in ((measured, _COLUMNS, ""), (reported, _REPORTED_COLUMNS, _REPORTED_HEADING)):
        if not group:
            continue
        method = _method_of(group[0])
        shown = columns[method] if method else tuple(group[0].keys())
        if any(r.get("rid") for r in group):
            shown = ("rid", *shown)  # the handle an answer cites (kernel.citations)
        table = _blocks(group, shown)
        parts.append(f"{heading}\n{table}" if heading else table)
    return "\n\n".join(parts)


def render_compact(envelope: tools.Envelope, columns: Sequence[str] | None = None) -> str:
    """What the model reads: the table, then the methodology. Never prose about
    findings: the model narrates, the tool reports. `columns` is for a tool
    whose rows are not readings; a readings result derives its own."""
    if envelope.status == tools.STATUS_ERROR:
        return _render_error(envelope)
    rows = list(envelope.data or [])
    if columns:
        # Chat's fixed genetic columns omitted ids minted in the envelope;
        # every rendering path must expose the handles the model can cite.
        if "rid" not in columns and any(r.get("rid") for r in rows):
            columns = ("rid", *columns)
        table = query.compact(rows, tuple(columns)) if rows else ""
    else:
        table = _readings_table(rows)
    body = table or "(no rows)"
    cut = [envelope.meta.cut] if envelope.meta.cut else []
    if len(body) > MAX_RENDER_CHARS:
        # Said only after the rows, this cut was invisible: the meta line still
        # read as complete and a model summed the rows it could see.
        shown = body[:MAX_RENDER_CHARS].count("\n")
        cut.append(f"cut: only the first {shown} lines of the table fit in {MAX_RENDER_CHARS} characters; "
                   "narrow the query using this tool's supported filters")
        body = body[:MAX_RENDER_CHARS] + f"\n… cut at {MAX_RENDER_CHARS} characters"
    # A cut answer says so before its rows: said after them, among the notes,
    # it was missed (`tools.Meta.cut`).
    lines = [*cut, "", body] if cut else [body]
    lines += ["", _meta_line(envelope.meta, cut_chars=len(cut) > bool(envelope.meta.cut))]
    if envelope.assumptions:
        lines.append("notes: " + "; ".join(envelope.assumptions))
    if envelope.next_steps:
        lines.append("next: " + ", ".join(envelope.next_steps))
    return "\n".join(lines)


def render_rest(envelope: tools.Envelope) -> dict[str, Any]:
    """What a browser reads: rows as objects, with the same meta block. The
    web client sorts and paginates these; it must never be handed a pipe
    table to parse back into the dicts it came from."""
    meta = envelope.meta
    return {
        "rows": [dict(r) for r in (envelope.data or [])],
        "count": meta.row_count,
        "total": meta.catalog_total or meta.row_count,
        "truncated": meta.truncated,
        **({"cut": meta.cut} if meta.cut else {}),
        "window": {"start": meta.window[0], "end": meta.window[1], "tz": meta.tz, "semantics": meta.window_semantics},
        "view": meta.view,
        "status": envelope.status,
        **({"error_kind": envelope.error_kind} if envelope.error_kind else {}),
    }


def _render_error(envelope: tools.Envelope) -> str:
    reason = "; ".join(envelope.assumptions) or "this lookup could not complete"
    hint = (
        "Fix the arguments and try once more."
        if envelope.error_class == tools.ERROR_RECOVERABLE
        else "Do not repeat this call. Continue with what you have, or tell the person it is unavailable."
    )
    return f"error ({envelope.error_kind}): {reason}. {hint}"


def _meta_line(meta: tools.Meta, *, cut_chars: bool = False) -> str:
    # A tool whose data has no time axis (genetics) reports no zone, and gets
    # no window line: "window=all recorded data, tz=, dates=tz_exact" on a
    # genotype answer is three tokens of noise and one false claim: a
    # genotype is not dated at all, exactly or otherwise.
    bits: list[str] = []
    if meta.tz or any(meta.window):
        span = f"{meta.window[0]}..{meta.window[1]}" if any(meta.window) else "all recorded data"
        bits += [f"window={span}", f"tz={meta.tz}", f"dates={meta.window_semantics}"]
    if meta.view:
        bits.append(f"view={meta.view}")
    bits.append(f"rows={meta.row_count}")
    if meta.catalog_total:
        bits.append(f"of {meta.catalog_total}")
    if meta.truncated or cut_chars:
        bits.append("truncated")
    return "(" + ", ".join(bits) + ")"


def envelope_meta(envelope: tools.Envelope) -> dict[str, Any]:
    """MCP's metadata beside the rendering; chat carries the complete artifact."""
    return {
        "status": envelope.status,
        "row_count": envelope.meta.row_count,
        "truncated": envelope.meta.truncated,
        **({"error_kind": envelope.error_kind} if envelope.error_kind else {}),
    }
