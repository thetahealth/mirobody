"""The kernel: the code the three stages share.

A reading is collected in `collect/` (① Collect), coded in `standardize/`
(② Standardize) and answered from `agent/` (③ Agent). Each stage's own work is
in its folder; what more than one of them uses is here, once: the vocabulary,
the rules a reading obeys, and the plumbing every stage runs on. These are the
library a `pip install mirobody` ships, stdlib + numpy: nothing here opens a
connection, reads a clock it was not handed, imports a third-party package
other than numpy, or imports one of the three stages.

`kernel.infra` is the shared code that cannot be that: the database, the model
clients, configuration, HTTP. It may import third-party packages, still no
stage, and only the stages import it, so none of it reaches a base install.
import-linter enforces all of this (`pyproject.toml`).

What a printed name or unit is, the vocabulary:

    "血红蛋白" ───── resolver ─────────▶ LOINC 718-7      offline, from the shipped bundle;
                                                          a miss is unresolved, never a guess
    "mmol/l" ─────── units ────────────▶ UCUM mmol/L      normalize, family, convert, molar mass
    any surface ──── lexical, zh_fold ─▶ index key        the folds the bundle was built with
    "阴性" "5.6" ─── value_scale ──────▶ Ord / Qn         which LOINC scales a value admits

`bundle` reads the LOINC tables those modules answer from; `_strtab` holds
them as blobs plus offsets.

What a reading passes through, and which module decides each step:

    vendor payload ─ decoders.decode ──▶ series.Fact      the vendor's JSON becomes facts
    Fact ─────────── metrics ──────────▶ shape            what this metric IS: state_class,
                                                          aggregation policy, canonical unit,
                                                          local-day window (res/catalog/metrics.tsv)
    Fact ─────────── quality ──────────▶ admit / reject   only the impossible is rejected,
                                                          with a reason code (collect/observations.py)
    instant, zone ── local_day ────────▶ local date       which zone, how trustworthy, which day
    facts of a day ─ series.aggregate ─▶ one number       deltas summed, spans unioned,
                                                          provider dailies projected
    sources of a day series.elect ────▶ one authority     measurer > echo, coverage, freshness
    stored row ───── overlay ──────────▶ corrected view   a correction is a layer, never a rewrite
    request ──────── query ────────────▶ one tool         `query_health_indicators`: schema,
                                                          dispatch, window, envelope
    tool result ──── tools ────────────▶ envelope         status, fault class, retry ledger
    log line ─────── ops ──────────────▶ ids and counts   never a value

Beside the reading path: `meds` (medications are plans, doses and
adherence, not readings; their own tool, `query_medications`), `citations`
(the format an answer cites its rows in, and the check that every number in
it traces to one), `connect` (what a credential and a pull promise),
`sink` (what writing a row twice means), `events` (the wire-neutral agent
event vocabulary a consumer's own runtime emits and its adapters translate),
`evidence` (statistics produce the evidence a model only narrates: deviation /
trend / recovery / gap detection under an injected policy, and the narrative
rules a summary must obey), `memory` (the profile document a rewrite
regenerates and an agent reads, with the watermark that says what is fresh),
and `decoders/` (one decode table per vendor, with samples shipped for a
consumer to run against its own decoder).

The plumbing, stdlib only and stateful where a process is: `req_ctx` (the
per-request facts, language, zone, trace id, that every layer below a router
reads), `tasks` (background work that is not garbage-collected mid-flight),
`plugin_dirs` (a configured directory of providers, tasks, tools or an agent,
made importable), `i18n` with `locales/` (user-facing strings in five
languages), `file_types` (a file's MIME type and document kind, by name and
then by bytes), `coerce` (a value that arrives as text and must not raise) and
`llm_output` (a model's free text, with its wrappers peeled). A rule module
above is handed a language or a zone as an argument; none imports `req_ctx`,
`tasks` or `plugin_dirs`.

"""
