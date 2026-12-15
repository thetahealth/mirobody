# `standardize/aggregate`: daily summaries from the device point buffer

A device sends points (`series_data`: one row per person, indicator, source
and instant). This package turns a day of points into that day's figures
(`dailyAvgHeartRates`, `dailyTotalSteps`, ...), writes them as day-grained
observations through `collect/observations.py`, and elects which source's
figure each day publishes.

## Which day a point belongs to

The catalogue decides, per metric: `metrics.METRICS[name].window` is `00:00`
for a plain calendar day and `18:00` for a night (the sleep stages,
`napDuration`), which is dated by the evening it opened. `windows.py` turns
that into one SQL branch per window; the branches partition the input, so a
point is counted once. Names were once split with `LOWER(indicator) LIKE
'%sleep%'`, which moved 58 vendor-dated `daily…Sleep…` figures a day and
missed `napDuration`.

A day's bounds:

* **begin**: computed in SQL (`windows.day_begin_expression`): the point's
  instant read in its row's `timezone`, stepped back by the window, dated,
  given the window's clock time and converted back to UTC;
* **end**: the same wall clock one local day later in that zone
  (`_local_days_later`), so a daylight-saving day is 23 or 25 hours.

For Asia/Shanghai, a point at local 2025-10-30 12:00 begins a plain day at
2025-10-30 00:00 local and a night at 2025-10-29 18:00 local.

A row's `timezone` is an IANA name or a fixed offset spelled `UTC±HH:MM`
(an Apple record read in its own offset). Postgres reads `UTC+08:00` the
POSIX way, eight hours west, so `windows.local_expression` and
`utc_expression` apply an offset as an interval instead.

## One pass

```
series_data
    ↓ get_trigger_tasks (updated since the cursor) / _get_tasks_for_user_date_range
CalculationTask: (person, indicator, rule, day begin, zone)
    ↓ calculate_batch_aggregations: per day begin, per person and day
    ↓   (two zones that date and end the day alike, `Asia/Shanghai` and
    ↓   `UTC+08:00`, are one day, written under the IANA name)
summary rows: daily{Method}{Indicator}.{source}, with unit and timezone
    ↓ AggregateDatabaseService → observations.ingest_legacy_rows
th_observation (an equal row is skipped, a changed one amends it)
    ↓ election.elect_range over the days written
th_day_authority
```

* **Incremental** (`AggregateIndicatorService.process_incremental`): every
  person's points of the last three months whose `update_time` is after the
  task's cursor; with no cursor, those updated in the last 24 hours. The task advances the cursor to the newest
  `update_time` it processed.
* **A date range** (`recalculate_date_range`): one person over any span, or
  everyone over at most 30 days; longer spans run in 30-day chunks. The
  calendar days are inclusive and each chunk starts at midnight, so a first
  sample at noon cannot hide the next chunk's early-morning samples.
  `ingest/services/repair_reconcile.py` uses it after a repair sweep. With
  `sweep_source`, one person's figures from that source dated in the range
  that the pass does not write again are retracted
  (`observations.retract_unproduced`): `mirobody import apple --into` uses it,
  so a reading whose zone changed does not leave its old day's figure. This
  pass requires complete computation before writing or retracting figures;
  a failed calculation returns an error and leaves the old figures visible.

## The methods

The rules come from `IndicatorInfo.aggregation_methods` of every SERIES
indicator (`rule_generator.py`); each method becomes `daily{Method}{Indicator}`
(`kernel.metrics.build_indicator_name`, where `sum` is named `Total`, like
`total`). The read side maps a generated name back to its source the same
way, over the same rule (`kernel.metrics.daily_aggregate_metric`, #333): the
catalogue carries no row for a generated name, so without it a daily row had
no label and no LOINC code, and fell back to its storage key with the
`.source` suffix still on it.

* In one GROUP BY statement per person-day: `avg`, `max`, `min`, `sum` /
  `total`, `count`, `stddev`, `variance`, `last`, `first`, `median`, `p95`,
  `time_of_max`, `time_of_min`, and the thresholds `pct_below_N`,
  `pct_above_N`, `tir_L_U`.
* With a query of their own: the hypoglycaemic events (`hypo_event_count`,
  `hypo_event_times`, `hypo_event_details`), `gmi_14d` (fourteen local days,
  at least 70 % sensor coverage), and `sleep_onset_latency`,
  `morning_hr_jump`, `nighttime_resting_hr`.

`value` is text. Every cast goes through `_num()`, which reads a value that
is not a number as NULL, so one stray point does not fail the statement. A
person-day that fails anyway is logged and skipped in an incremental pass;
a sweeping recalculation aborts instead, including on a custom derived
method's failure. Points stored under `task_id = "filtered_out_of_range"` (outside
their plausible range, `collect/ingest/services/upload_health.py`) are never
aggregated.

An aggregator hub (`apple_health`) records one event under several
`source_id`s, so for hub sources only one `source_id` per (person,
indicator, source) is read; other sources use `source_id` for time-sliced
pulls and are read whole.

## Election

`election.py` decides, once and on the write side, which observation a
(person, series, local day) publishes: a measurer before a profile echo,
then coverage, then measurement freshness, then the deployment's
`th_data_source_priority`. A candidate whose duration exceeds its window
(forty hours of sleep in one night) is rejected and the rejection is a row of
`th_check_result`. Every reader joins `th_day_authority`; none re-decides.

For generated daily summaries, `apple_health`, `apple_health_export` and
`apple_health_watch` remain separate streams. Before competing with other
vendors, their valid alternatives elect one Apple representative by source
class, actual measurement freshness, coverage, then static priority. The
freshness lookup uses the maximum valid `series_data.time` from the same
source-id winner and catalogue window as SQL aggregation (including DST and
the 18:00 sleep-day anchor). Filtered points, nonnumeric values and losing
source IDs cannot refresh a stream. Display names are not device identities.

Freshness takes precedence only when every valid alternative has retained
sample evidence; otherwise the existing deterministic ranking applies. Equal
measurement times fall back to coverage and priority. Reimporting an old
export does not refresh its measurements: neither database write time nor a
summary's synthetic day boundaries count. The representative then competes
with other vendors under the ordinary coverage-first policy. Values are
never summed across transports, validation still rejects impossible totals,
and the authority row records the Apple transport policy in `rule`.

## Running it

| | |
| --- | --- |
| Schedule | every 4 minutes (`task.py`), registered by `startup.py` |
| Cursor and lock | the shared scheduler's (`mirobody/kernel/infra/scheduler.py`) |
| Range chunk | 30 days |

The tests are in the maintainers' local suite; the live-database ones need
`MIROBODY_TEST_PG_DSN`.
