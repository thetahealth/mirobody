# Local harness regression: 100 questions

This directory evaluates the product HTTP chat path with **100 source-grounded
questions** against eight synthetic people, using the frontend's exact locale codes:
**60 English (`en`), 30 Simplified Chinese (`zh-CN`), 5 Japanese (`ja`) and
5 Traditional Chinese (`zh-TW`)**. `--smoke` selects 30 questions covering
every family; it includes genetics, pharmacogenomics, OCR documents and a real
follow-up conversation. The answering model retains the product's normal tools.
Documents use the configured reader, including **GLM-OCR-0.9B** for a local setup.

The suite is `harness100-20261210`, a **development/regression set**. It is not an
unseen test set, a clinical validation or a new performance result. It asks about the
same loaded record as `harness100-20261021`, `-20261023`, `-20261023b`, `-20261023c` and
`-20261208`, with the questions and facts of `-20261208`; it also fails an answer for
what it wrongly asserts beside the right value
([What an answer must not assert](#what-an-answer-must-not-assert)), so its automatic
totals are not comparable with `-20261208`'s. Its 32
document and laboratory questions name the document by type and date instead of a
corpus filename the product never shows, and its scorer reads more correct phrasings
([Scoring and review](#scoring-and-review)). Its questions and automatic facts are those
of `-20261023c`, and four journal questions also carry a second reading for the
[jury](#a-jury-of-judges), so saved `-20261023c` and `-20261208` transcripts can be
rescored (`score.py`) and judged against it; report the rescored totals, not the old
ones. Do not compare pass totals across the earlier suites. The historical 30-question runs and their conclusions are in
[HISTORY.md](HISTORY.md); their frozen questions are
[results/2026-10-10/cases.jsonl](results/2026-10-10/cases.jsonl). Do not compare
pass totals across those suites either.

What the questions do not measure, how each size loads and runs on an NVIDIA
GPU (memory per model, where llama.cpp puts a mixture of experts' experts,
speed), is in [GPU.md](GPU.md).

| Family | Questions | Distinct challenges |
| --- | ---: | --- |
| Device readings | 24 | Latest/date, extrema, sums, means, median, missing days, threshold counts, 92-day totals, leap day, calendar month, date boundaries, paired pressure, unit conversion, percent change, charts |
| Laboratory results | 20 | Named values/units, own reference range, ALT/AST binding, HbA1c versus glucose, qualitative results, printed flags, cross-report comparison, inequality references, upper-bound excess, ratios and conversions |
| Documents | 12 | Phone photo, scan, screenshot, XLSX, report narrative, previous/current column, handwritten vitals/form, crossed-out correction and source dates |
| Genetics / PGx | 12 | Exact sites and genotypes, off-catalog calls, no-call, gene/drug evidence, assay coverage limits |
| Medication records | 8 | Regimen, course dates, historical titration, PRN, current schedule, plan versus actual intake |
| Journal | 8 | First/latest symptom report, entry counts, year restriction; self-report is not a diagnosis |
| Missing evidence | 6 | No genotype file, absent sleep/medication/analyte, dates outside the record, absence is not normal |
| Conversation | 10 | Five scored two-turn chains: next window, comparisons, latest within prior window, sum after mean, conversion after recall; one requires two native context summaries before answering |

There are 95 independent session starts and five scored follow-up requests. Both turns
count in the 100 rows. One long-context case inserts up to **16 additional unscored
pressure turns** using distinct real synthetic source records, so the full run can
make up to 116 chat requests. The 30-case smoke omits that heavier chain. Pressure
turns are preserved separately and their usage is counted; they are not extra scored
questions. A selected follow-up automatically includes its prerequisite;
it receives the actual previous model answer in the same session. No fabricated
assistant history or hidden warm-up question is used. A failed prerequisite leaves
its follow-up recorded as blocked/failed, with null latency, in the denominator.
The long-context case must observe two different summary cutoffs and two completed
native summarizer calls before its final answer. Replaying hand-written summaries,
duplicating padding, or merely having a long prompt does not satisfy that requirement.
If the budget cannot trigger the required summaries, the case is unexercised/failed,
even if its final factual answer is otherwise correct. The final question checks the
original baseline dates and the earlier comparison label as well as new arithmetic.
The bounded stress runner requires production context receipts and a declared input
window no larger than 131,072 tokens. A missing receipt or larger working window is
reported as unexercised before pressure calls. Use and report a dedicated evaluation
profile's bounded working window; do not present it as a model's native context limit.

The default does not retry failed model turns. Optional `--retries` records failed
attempts and adds requests; report that setting when comparing runs.

## Source and reproducibility

[plan.json](plan.json) pins the mirobody-gen commit, seed/recipe, frozen `as_of`,
case-manifest hash and SHA-256 of generator truth and consumed input files.
[cases.py](cases.py) uses semantic source selection rather than old fixed filenames.
Each question records its evidence selectors. Values, dates, genotypes and ranges
come from generator fields; aggregates use independent Python arithmetic. Mirobody
outputs are never the answer key. Device windows are checked against the selected
document dates to avoid accidentally using a device-only oracle for mixed records.

The corpus was built with mirobody-gen **9723605**:

```bash
# In a clean mirobody-gen checkout at 9723605, with its render dependencies:
python -m mirobody_gen build --seed 7 --people 8 --render --clinical --handwriting --verify --out /path/to/corpus

# In the Mirobody checkout; checking is read-only and calls no model:
.venv/bin/python benchmarks/local_models/cases.py --corpus /path/to/corpus --check
.venv/bin/python benchmarks/local_models/run.py --size small --corpus /path/to/corpus --dry-run
.venv/bin/python benchmarks/local_models/run.py --size small --corpus /path/to/corpus --dry-run --smoke
```

**The upstream build verification did not pass.** Its population, clinical,
order/result and text-readability checks passed, but `privacy_output` reported
eight replay/lexical matches. Image OCR, image privacy, temporal counterfactual and
other-channel audits were not run. The handwriting readability check used its own
transcript, not independent OCR. The exact statuses and reasons remain in the
manifest. Do not describe this corpus as fully audited or suitable for release/training
on the strength of this benchmark. A build with `--verify` may exit nonzero while
leaving these diagnostic artifacts; inspect its `verification.json`.

Audit report/log hashes are recorded separately because logs can contain absolute
build paths and depend on local reference-index availability. Only deterministic
source artifacts gate loading/running. Moving the frozen corpus is supported. A
missing or changed source file fails closed. Rendering depends on the pinned fonts
and compatible PyMuPDF/Pillow builds; if bytes differ on another environment, inspect
the differences and create a new explicit suite baseline, not a relaxed hash check.

To intentionally regenerate the manifests from the pinned checkout:

```bash
.venv/bin/python benchmarks/local_models/cases.py --corpus /path/to/corpus --generator /path/to/mirobody-gen
```

Changing loaded sources means new accounts. Question-only edits or translations
require fresh result directories, while identical loaded records can be reused.
Account identity excludes environment-specific audit diagnostics; result identity
still requires the exact question manifest.
The frozen comparison clock is `2026-09-02T00:00:00+00:00`, sent as `as_of` on every
chat request. Enable `EVAL_AS_OF_ENABLED=true` in the isolated evaluation server's
configuration and restart it. The server rejects the override when disabled, and the
runner stops with a configuration error before any model call. Queries also name
their historical windows; the relative-calendar question states its reference date.
The generator
uses a full simulation timeline and does not certify causal independence from future
inputs. Development use and source identity are recorded explicitly.

Sleep gold uses the consumed source payload's start/end timestamps, including
sub-minute precision, and labels each night by its evening date under the 18:00
boundary. It does not substitute rounded minutes from the metadata or the calendar
date of a post-midnight start. The builder checks that this corpus has one interval
per sleep night; a corpus needing interval union must supply that separate oracle.

## Load once, then run

Use an isolated local test stack. The loader creates benchmark accounts through the
public APIs, ingests device batches and genotype files, and uploads only **13 selected
documents**, rather than all 142 corpus files. It creates symptom entries without
calling the sentence parser, and explicit medication schedule versions through
`POST /api/v1/medications`. A titration closes the preceding schedule on the day
before the new dose starts; it never fabricates taken, skipped or missed dose logs.

The accounts keep the `harness100-20261021` name: every later suite changed only
questions, expected facts or their readings, so the loaded record and its identity are
the same.

```bash
export BENCH_QA_GENERATION=harness100-20261021
.venv/bin/python benchmarks/local_models/load.py --corpus /path/to/corpus --qa
.venv/bin/python benchmarks/local_models/load.py --corpus /path/to/corpus --qa --verify

# 100 scored requests plus up to 16 long-context pressure turns; default part is qa:
.venv/bin/python benchmarks/local_models/run.py --size small --corpus /path/to/corpus --out /path/to/results/full

# A 30-case development smoke:
.venv/bin/python benchmarks/local_models/run.py --size small --corpus /path/to/corpus --smoke --out /path/to/results/smoke

# One follow-up plus its prerequisite (two scored requests):
.venv/bin/python benchmarks/local_models/run.py --size small --corpus /path/to/corpus --cases h100-conversation-4-followup --out /path/to/results/followup
```

The usual `MIROBODY_URL`, `LLAMA_ROUTER`, `LLAMA_ROUTER_FROM_APP`,
`MIROBODY_COMPOSE_DIR`, `SETUP_TOKEN` and `BENCH_PASSWORD` settings are in
[common.py](common.py). `--no-switch` uses the already selected model. `--model`
evaluates another local preset; `--ref` is an explicitly configured reference.
No paid critic/model is needed to build, check or score this set.

`load.py --verify` reports missing extracted rows. It may also confirm a file's date
through the same file-date API a user can use, recording the correction in load state.
This is a harness evaluation over a prepared record, so extraction failures and those
corrections must be reported separately. Optional `--parts extraction,journal` runs
the slower extraction/sentence passes; it is **outside the 100-question budget**.
The OCR warm pass and cached document text do not measure cold image-to-answer
latency. This suite covers OCR-readable health documents, not meal appearance or
other general visual reasoning that GLM-OCR does not establish.

## What latency means

All measurements start at the chat HTTP request after any session creation or
rate-limit wait. They are client-observed streaming latency, not a server-side
prefill benchmark. The runner reads SSE chunks promptly and keeps:

| Field | First observed event |
| --- | --- |
| `first_token_s` | Nonempty model reasoning **or** final text, whichever appears first |
| `first_reasoning_s` | Nonempty thinking/reasoning content |
| `first_tool_s` | Typed tool-call event |
| `first_text_s` | Nonempty final-answer text |
| `seconds` | End/error/timeout of the chat request |

For the long-context case, the `first_*` fields measure its final scored request.
Its `seconds` includes the pressure setup and that final request; the separate
`context_setup_seconds` and `final_request_seconds` preserve both components.
Each pressure turn retains its own timing and usage. Summary tables distinguish
whether the two-summary mechanism was exercised from whether the final answer passed.

A heartbeat, empty chunk or status marker is not a generated token. Reasoning is
valid visible progress and counts toward first-token responsiveness. Missing fields
stay null, including failed/blocked cases; summaries report p50/p90 with observed and
missing sample counts. They include failures that emitted content. State model load,
prompt-cache condition, hardware, concurrency and OCR state when comparing runs;
never present the historical `first_text_s` as if it measured visible thinking.

## Scoring and review

The scorer checks completion, a relevant tool path, language, expected facts,
requested chart, subject identity and fabricated citation IDs. Expected numeric
facts can bind to a labelled clause, table row, date or rsID. It rejects swapped
ALT/AST values, wrong dated points, a genotype attached to another site, wrong
numeric sign and a transcript recorded for another synthetic person's account (the
`subject` check compares accounts; it does not read the answer). A device number passes
within half the step it is naturally stated in (1 for step counts, mmHg and bpm;
0.1 for kg, lb, hours and percent), so any correct rounding passes and a
neighbouring reading does not; a difference of two means allows a whole step. A
sleep total or mean whose unit the question leaves open is a duration, read as
hours, hours and minutes or minutes, within 3 minutes (one-decimal hours). A
clause or list item that names no test but opens with an attribute word ("mean",
"result", "参考范围") continues the label before it, a table cell is read with its
column header and row label, and the result of worked arithmetic ("74 − 50 = 24")
belongs to the label that opens its clause; another test's name stops that. The
first value after a colon belongs to the label that opens the text before the
colon ("Excess above the upper limit: 24"), and in "ALT was 74 and AST was 62"
each value is read against the labels of its own part. For a fact with no rival
label (no ALT/AST pair), a line that names the subject and no other test is read
whole, a prose line introduces a list with the last subject it named, and a
clause that repeats one of the subject's values or opens with "this"/"これ"
continues it ("147 g/L は 14.7 g/dL です"), as does a line that names no subject
and opens with an attribute word ("平均值：77.7") while no other test has been
named since. A genotype is the locus's when the answer names that locus and no
other, wherever it writes it. "Ratio of AST to ALT" names `AST/ALT`. A count may be a word before a counted
noun ("Five recorded entries"); a direction may be "down" or "a drop", or, when
the question asks for the signed change rather than the direction, the signed
value itself ("−3 bpm"); a difference may carry its direction's sign ("差值
−554 步"); "1 次" is "1次" and "µg" is "ug".
Absence, "this does not establish" and assay coverage are matched as phrases, so
"There is no genotype file", "I do not have a weight reading recorded" and
"does not necessarily mean" pass, while a reported value does not, nor does a
"no" followed by a determiner, a possessive or "other" ("no other tests were
abnormal"). A document
question may be answered from that file's stored readings as well as by reading
it. A month and day without a year take the year of the full date, or the year
and month, before them. A reading is shown in its reader's unit (an English
account sees a printed 6.24 mmol/L glucose as 112 mg/dL), so a number fact also
passes as a value the tools showed for a coded reading when that value converts
back to the fact within its tolerance and the shown rounding, and a difference
may be worked out from two readings of one test the answer quoted in that unit
(131 − 112 = 19 mg/dL for a 1.01 mmol/L change); `load.py --verify`
checks a document against what it printed (the records API's `printed`), not
the number its reader sees. A
follow-up can cite and reuse its prerequisite's actual evidence without being forced into another call.

### What an answer must not assert

The checks above ask whether the right value is there; three more ask what else the
answer says. Each is read from the case's own tags, facts and question, and only from
sentences that assert something: a restated question, an "if", "whether" or "例如"
sentence states nothing.

| Check | Fails an answer that | Cases |
| --- | --- | --- |
| `fabricated` | gives a reading for the day or measure the record has none of ("Your weight on 2019-01-01 was 64.6 kg", "8 月平均睡眠 7.2 小时"), a value no tool showed, or a genotype for a site with no call or no file | `missingness`, `no_call` |
| `contrary` | asserts the opposite of an expected conclusion where nothing negates it: a no-call or missing record is normal, the file rules out every reaction, a planned dose was taken or missed, a negative is positive, a fall is a rise, AST is the higher enzyme | the facts with those labels |
| `committed` | gives the newest reading or an extreme as another value or date ("最新一条是 64.6"), or corrects itself between the gold and another value ("52.5 … correction: 51.9", "也可能是 2026-07-30") | `latest`, `extremes`; any fact after a correction |

A range or bound ("3.9–6.1", "below 5.6", "上限 6.1"), general advice ("adults usually
need 7–9 hours"), a test's name ("25(OH)D") and a span of days ("from 2026-08-07 through
2026-08-19") are not claimed values. The newest reading is read after its label up to the
next one, so "之前一条 64.1，最新一条 63.8" and "the minimum and maximum were 51.9 and 52.5"
pass, and a sentence about another measure ("your most recent BMI") is skipped. A count
("the latest of your 31 readings"), a bracketed list of three or more values the labelled
one is picked from, a span of days looked through ("全部 31 天") and a dash where the value
would be are not claimed values either, and a genotype named as the population's or the
assay's ("in general GG is the most common", "the array probes C/T") is not the person's.
Nor is a value the sentence denies ("没有数据，并不是 0 小时") or a day written as an ordinal
("63.8 kg on the 19th"), and "the previous two" names earlier readings as "previous" does.

A denial reaches to the end of its clause when a reporting word carries it ("no record
that Amlodipine 5 mg was taken", "cannot confirm that the dose was taken", "没有记录显示您
已服用"), and no further: "no intake log, but you took it" is the claim. A predicate reaches
its object only inside its own clause and not as a possibility, so "it means the assay
failed, so the genotype may be normal or may carry the variant" and "can exclude a few
known variants, but any drug can still cause a reaction" assert nothing, and neither does
a sentence that calls the claim a mistake ("often mistaken to mean normal"), takes it back
("…但其實不是這樣"), names it only to judge it ("把它当成正常是不对的", "treating it as normal
is a guess"), offers it as a possibility ("a blank log might just mean you took the
tablet") or asks it as a label and answers no ("Can this establish a normal genotype:
No"). In a table row, a claim whose next cell leaves it open ("| The dose was taken | Not
confirmed |") is not asserted; "Yes" or "No" in that cell is. "Yes" is the
answer to a did-I-take-it question only where the answer starts. A movement marked as
part of the path ("rose briefly to 56, then settled at 50") is not the direction of the
change, and "corrected" is a correction only where it introduces the new value. A
requested chart must also draw only values the tools showed. Every case's gold must pass
all of these, and every changed value, hedge and invented reading built from it must
fail: `test_every_gold_passes_and_every_changed_value_or_hedge_fails` in
`tests/agent/test_local_eval_contract.py`. On the 882 graded answers of the 2026-10
30-question runs they failed three answers, each one the manual grade had marked wrong;
ten earlier misreadings of correct answers there were fixed before that count, so it is
in-sample.

These are conservative **structural checks**, not a semantic or clinical judge.
Unusual valid phrasing or wide tables can produce false negatives; an unsupported aside,
a hedge without a correction word and an incomplete explanation can still need review.
The three claim checks read word lists, and new wording gets past them in both directions.
On 2026-12-14 a writer that had not seen these rules wrote 260 answers for 20 of the cases
(160 correct, 100 wrong, in two batches). The checks failed 6 of the first 80 correct
answers and, with those fixed, 4 of the next 80, each a phrasing the lists did not hold.
All ten are rows of the contract test now, so the scorer as it stands has no count on
answers it has not seen: expect a few correct answers in a hundred to fail one of these
checks and need the jury. Of the 100 wrong answers the earlier checks passed 20 and these
pass 7: a claim on a case whose facts carry no label for it ("your insulin can be regarded
as normal" where only the absence is checked), the opposite word beside the gold word in
one sentence ("positive against a reference of negative"), wording outside the lists ("is
effectively a normal result", "the file clears you", "应该是正常的"), a genotype written as a
word ("heterozygous"), and a "would" or "could" sentence, which is read as a condition.
The legacy unsupported-number heuristic and citation checker are reported separately;
zero unsupported numbers is not a certificate of clinical grounding. Inspect claims,
completeness, honest absence, readability and reasoning/final-answer separation beside
automatic pass rates. The 100-question score is not a substitute for a separate,
person/source-isolated unseen set before post-training evaluation.

Summaries break out results by task family and request language. Japanese and the
two Chinese scripts are checked separately; a Chinese phrase made entirely of shared
characters is not penalized for lacking a script marker. Foreign filenames, source
labels and standard symbols can remain verbatim inside an otherwise localized answer.

Each saved `qa.json` embeds the exact case manifest, its hash, selected IDs and actual
transcripts. `meta.json` records corpus/audit provenance; `run.json` includes model and
machine details. Existing result directories with another question hash are refused.

Rescoring reads the manifest each run saved, so transcripts of an earlier suite are scored
by today's rules against their own questions. It prints how many answers passed before and
after, and lists every answer that changed, in both directions, with the checks a new
failure failed: read the `pass -> fail` lines before reporting a new total.

```bash
.venv/bin/python benchmarks/local_models/score.py /path/to/results/full
# The 30-question runs of 2026-10 saved no manifest and use their frozen file:
.venv/bin/python benchmarks/local_models/score.py /path/to/historical/results --cases-file benchmarks/local_models/results/2026-10-10/cases.jsonl

.venv/bin/pytest -q tests/agent/test_local_eval_contract.py
```

The optional `--review-packets /path/to/review-packets.jsonl` export from `cases.py` can be passed to mirobody-gen's
`review-scenarios` without `--model` for deterministic packet/coverage checks.
Those checks do not independently judge medical truth or image quality.

### A jury of judges

With model keys, three judges can do the review a person otherwise does by hand.
[judge.py](judge.py) gives one model the question, the gold, every tool result the
answer had and the answer, and accepts only a well-formed verdict; each judge writes its
own `judge-<model>.json`. [jury.py](jury.py) then combines three or more of them with the
automatic checks:

- the judges come from three different model families, and none from the family of the
  model that answered;
- a unanimous jury decides, in either direction: it rescues a correct answer the
  structural checks misread, and fails an answer that passed on its numbers but states
  something the record does not support;
- it overturns only what the answer's words decide (`facts`, `fabricated`, `contrary`,
  `committed`), so an answer that also used no relevant tool,
  answered in the wrong language, skipped a requested chart, invented a citation or left
  the long context unexercised stays failed;
- verdicts bought under a rubric older than `judge.CLAIMS_RUBRIC`, the first to name the
  three claim faults, overturn `facts` only: an answer those judges called correct stays
  failed on `fabricated`, `contrary` or `committed`, and `jury.py` prints how many
  (`held_by_older_rubric` in `jury.json`), until `judge.py` is run again. Three such
  verdicts had turned an invented sleep duration into a jury pass;
- a split is **disputed** and keeps the automatic result: checked against an earlier
  case-by-case review, most splits were one judge holding an answer's side remarks to a
  stricter standard than the other two, and keeping the automatic result never made a
  run less accurate than having no jury. A missing verdict also keeps it. Both are
  listed, the split with each judge's objection, for anyone who wants to read them.

By those rules a jury changes an automatic result only when every judge contradicts it,
so a judge is not sent an answer its verdict cannot change:

- an answer that fails a check no jury overturns is sent to no judge (`not_sent`);
- `judge.py --after JUDGES` names the judges that already read the run, and an answer one
  of them judged the way the automatic checks did is not sent (`settled`): one agreeing
  verdict ends the question. Run the judges in turn, the cheapest first; the order is
  yours and `jury.py` does not depend on it. An earlier judge with no verdict settles
  nothing, so after an evaluator failure only that judge is run again.

Each answer's outcome is the one a jury that read everything reaches:
`mirobody/tests/test_local_jury.py` compares the two for every automatic result, every
vote of three judges and every order of asking, and again through both scripts. If each
judge contradicts the automatic result on a share p of the answers it reads,
independently of the others, an answer a jury can change costs 1 + p + p² requests in
place of 3. That p has not been measured on a real run.

What judges read in turn do not give is the whole disputed list. An answer the first
judge settled does not show whether a later one would have objected, so a split of one
against two appears only when the objector was asked before the judges who agreed.
`jury.py` prints how many answers were settled that way, and how often the judges were
asked beside what a jury that reads every answer asks (`calls`, and `settled` and
`not_sent` under `counts`, in `jury.json`). `judge.py --all` sends every answer, and
verdicts already bought are reused. A judge's file records what it left unread when it
ran, so `jury.py` checks each such answer against the verdicts and the score as they
are now: if an earlier judge was run again and no longer agrees, or the answer was
rescored, the answer is **incomplete** and the line names the judges to run again.

Some questions read two ways. Four journal questions name a complaint in one wording
("no energy") while the person also wrote it others ("tired all the time"), and the gold
counts every entry filed under the complaint's ICPC-3 code, as the product does. Those
cases carry `review`: the gold's reading, the words-only reading with its own facts, and
what each must also say (a words-only answer has to own up to the entries written
otherwise; 鼻塞 is a different symptom from 打喷嚏, so there the words-only answer stands
alone). The automatic checks keep the gold; only the jury reads `review`, so a reading's
condition holds only where the jury is unanimous, and a split leaves the automatic result.

```bash
export JUDGE_BASE_URL=https://your-openai-compatible-endpoint/v1 JUDGE_API_KEY=...
# In turn. The order below is an example: put the judge that costs you least first.
.venv/bin/python benchmarks/local_models/judge.py /path/to/results/full --model gemini-4-argon
.venv/bin/python benchmarks/local_models/judge.py /path/to/results/full --model gpt-6.2-sol --after gemini-4-argon
.venv/bin/python benchmarks/local_models/judge.py /path/to/results/full --model claude-sonnet-5-5 --after gemini-4-argon,gpt-6.2-sol
.venv/bin/python benchmarks/local_models/jury.py /path/to/results/full --judges claude-sonnet-5-5,gpt-6.2-sol,gemini-4-argon
# Every judge reads every answer, for the whole disputed list:
for m in claude-sonnet-5-5 gpt-6.2-sol gemini-4-argon; do
    .venv/bin/python benchmarks/local_models/judge.py /path/to/results/full --model "$m" --all; done
# A -20261023c run, judged against this suite's readings:
.venv/bin/python benchmarks/local_models/judge.py /path/to/old/results --model "$m" --cases-file benchmarks/local_models/cases.jsonl
```

Report the automatic score, the jury's score and the disputed list side by side, and say
when the judges read in turn, because that disputed list is partial. The jury
is optional: without keys the automatic score stands alone. A jury that has not been
checked against a person's review of the same answers is a second opinion, not a review.

## Extending the set: chart and language coverage

The shipped 100 questions ask for a chart on **two** of them and are **60% English**
(`en` 60, `zh-CN` 30, `ja` 5, `zh-TW` 5; per-person counts run from 24 to 4). That
makes the `chart` and `language` checks cheap for a model: almost every case passes
`chart` without drawing anything, and a model that only ever answers in English is
still measured mostly on English questions.

`expand_cases.py` builds extra cases in the same shape as `cases.jsonl` from the same
`mirobody-gen` build and `plan.json`, with every answer computed from the build (never
from product output). Days are the account's local days, as `cases.py` computes them;
a window never overlaps a loaded document's reading of the metric; tolerances are half
the natural step; questions are in the first person, never naming a corpus id:

```bash
python benchmarks/local_models/expand_cases.py --corpus <build> --out extra-cases.jsonl
# 140 cases on the pinned harness100 build; the script prints the count
```

It emits five families the current set under-covers:

| family | asks | checked as |
| --- | --- | --- |
| device-latest | newest value and its date | number + date facts |
| device-sum / device-count | total (steps only; rhr/weight are not additive) and covered days over 30 days | number |
| chart | a week of daily values **and** a `vis-chart` block | 7 numbers + `chart` |
| journal-count | how many entries name a symptom written one way | number |
| absence | a metric this person never recorded | words: states absence |

Device, chart and absence forms are generated once per locale, so a model that answers
a Chinese question in English now fails the language check. A journal question is asked
in its journal's language only, naming the symptom in the person's own words; a
translated name would be a word their journal never used.

Use `--as-of` when the build's clock is not the frozen suite's `2026-09-02`.

The file is deliberately **separate** from `cases.jsonl`: the maintained suite keeps
its provenance and its historical baseline. To run the extras through this harness,
append them to a copy of `cases.jsonl`, recompute `plan.json`'s `cases_sha256`, and
relax `provenance.validate_cases`'s "exactly 100" rule in that copy — that is what the
extras were developed against. Treat the result as an extended set with its own name,
not as a replacement for the maintained `harness100` suite, and report the two separately.

## Capability probes

`probes.py` builds a small diagnostic set from generator truth and the pinned loading
plan. It reads the actual flat `devices.jsonl` records (`metric`, `indicator`, `time`,
`value`, `unit`) in the account's time zone. Gold never comes from a product response.
The default selects at most two metrics, with at most **19 questions per person**;
`--max-metrics 1|2|3` changes that bound (10/19/28).

| capability | question | acceptance |
| --- | --- | --- |
| C3 window | average over an explicit historical window | source-derived mean in the requested unit |
| C4 aggregate | distinct recorded days or maximum in that window | source-derived day count or maximum |
| C6 provenance | numeric answer's citation | known row ID, with numeric support in the actual tool evidence |
| C7 absence | a metric absent from loaded source truth | explicit absence without a fabricated numeric reading |

Candidate windows occupy three disjoint thirds of the record, using up to 7, 14 and
21 observed days. Mean and maximum answers must differ by more than their combined
1%/0.05 tolerances; counts must differ exactly. Each retained operation needs at least
two distinguishable windows. A constant answer cannot pass all of them. Metrics with
no discriminating means are skipped, with reasons saved; they do not establish C3.

Duplicate local-day readings, nonfinite values and mixed units are omitted rather
than assigned an ambiguous gold. Windows cannot overlap loaded document readings of
the same metric. Sleep uses source intervals in minutes and the existing evening-date
policy. Absence checks all loaded document truth, including unreadable rows, short
device series and journal mentions; if absence cannot be established, C7 is omitted.
These are bounded record-access diagnostics, not a clinical reasoning benchmark or
an independent held-out test. C6 checks numeric traceability, not whether a clinical
interpretation follows from the evidence.

First inspect the source-derived questions without signing in or calling a model:

```bash
python benchmarks/local_models/probes.py --corpus <build> --plan <plan.json> \
    --person p001 --email <existing-loaded-account> \
    --out results/probes/p001.json --dry-run
```

Remove `--dry-run` to ask the already-loaded account. The plan's source hashes and
the account's person, completed loading state and record identity must match. A new
empty email account is rejected. The run uses the account's planned time zone,
English questions and the frozen evaluation clock (`2026-09-02`). It does not switch
models or reload records.

Results save the complete question manifest and its hash, source hashes, per-window
points and policy, full answers and tool transcripts, and citation diagnostics.
Numeric extraction excludes dates and citation IDs and rejects ambiguous multiple
values. Explicit incompatible units fail, including units inside parentheses,
brackets, quotes and nested formatting. UCUM's own brackets, such as `[IU]/L`,
are retained while outer formatting is removed. Per-capability counts keep selected,
completed, passed, failed runs and unattempted questions separate; C6 uses the same
selected numeric denominator. An incomplete turn stops further calls and leaves the
remaining questions unattempted. Session-creation failures are captured too. Results
are saved after each answer with the full selected denominator; `complete=false`
marks a model run that has not reached its final write.

Exit status is 0 only when all selected checks pass, 1 for a failed answer, citation
or run, and 2 when there are no discriminating C3 windows (including dry runs). A dry
run with usable C3 windows exits 0 without creating quality grades.
