"""The kernel: what health data *means*, as pure functions. stdlib + numpy.

A reading is collected in `collect/` (① Collect), coded in `standardize/`
(② Standardize) and answered from `agent/` (③ Agent); this package is the part
of that path that is not a database or a model call: the vocabulary and the
rules, and only those, so any other application can run the same ones.
Nothing here opens a connection, reads a clock it was not handed, imports a
third-party package other than numpy, or imports one of those three stages
(import-linter enforces it: `pyproject.toml`).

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
    facts of a day ─ series.aggregate ─▶ one number       deltas summed, spans unioned,
                                                          provider dailies projected
    sources of a day series.elect ────▶ one authority     measurer > echo, coverage, freshness
    stored row ───── overlay ──────────▶ corrected view   a correction is a layer, never a rewrite
    request ──────── query ────────────▶ one tool         `query_health_indicators`: schema,
                                                          dispatch, window, envelope
    tool result ──── tools ────────────▶ envelope         status, fault class, retry ledger
    log line ─────── ops ──────────────▶ ids and counts   never a value

Beside the reading path: `meds` (medications are plans, doses and
adherence, not readings; their own tool, `query_medications`), `connect` (what a credential and a pull promise),
`sink` (what writing a row twice means), `events` (the wire-neutral agent
event vocabulary a consumer's own runtime emits and its adapters translate),
`evidence` (statistics produce the evidence a model only narrates: deviation /
trend / recovery / gap detection under an injected policy, and the narrative
rules a summary must obey), `memory` (the profile document a rewrite
regenerates and an agent reads, with the watermark that says what is fresh),
and `decoders/` (one decode table per vendor, with samples shipped for a
consumer to run against its own decoder).

"""
