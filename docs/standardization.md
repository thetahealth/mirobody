# Standardization in depth

**English** · **[中文](standardization.zh-CN.md)**

The long form of the README's **② Standardize** stage: how a printed reading
becomes a coded, comparable one, step by step and module by module; what the
shipped vocabulary is, what it deliberately does not do, and which LOINC
release it is cut from. The reader-facing summary is
[site/standardization.md](site/standardization.md). Figures about the
vocabulary come from `res/loinc/fhir_loinc_bundle.NOTICE`, which the bundle
stamp keeps honest.

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/collect-standardize-agent-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="images/collect-standardize-agent.svg">
  <img src="images/collect-standardize-agent.svg" alt="Collect, Standardize, Agent: three stages, left to right" width="920">
</picture>
</p>

## From a printed line to a comparable reading

Every reading, whatever brought it in, passes through one writer,
`collect/observations.py` (`ingest()`), in one transaction. The steps it calls
live in `mirobody/standardize/` and `mirobody/kernel/` and
touch no database, clock or model, so the same input gets the same coding on
every machine. The running example is three reports of one test:
`LDL-C 2.48 mmol/L`, `低密度脂蛋白胆固醇 96 mg/dL` and
`LDL Cholesterol 101 mg/dL`.

### 0. Where a reading comes from

| Source | Module | Where a model takes part |
| --- | --- | --- |
| Lab report, photo, spreadsheet | `collect/files/services/indicator_extractor.py`: the table rules in `table_indicators.py` read every row that looks like a reading (columns mapped by header text, never by position); the model reads only what they leave. `indicator_store.py` hands the rows to `ingest()` | Reading the page. The prompt (`prompts/file_indicator_extract.py`) requires the name copied as printed, untranslated, because it is the key step 5 looks up. The model is never asked for a code |
| Wearable, Apple Health | `kernel/decoders/` converts each vendor field into the unit `kernel/metrics.py` stores it in; the route from a vendor payload to a stored row, with its aggregation and election, is [pipeline.md](pipeline.md) stages 1–8 | None |
| A journal sentence | `collect/sentence.py` splits `头疼，血压150/95` into a complaint and two readings, and `头晕嗜睡` into two complaints when each half codes and the whole does not; a part must quote the sentence, and negated, hypothetical or someone else's statements are not written | Splitting and typing. Codes come from step 5 |
| HTTP API | The name, value and unit as printed | None |

### 1. Keep the print (`observations.prepare`)

`name_text`, `value_text`, `unit_text`, `ref_text` and `flag_text` are stored
verbatim. Every derived column sits beside them; none replaces them.
`th_observation` is append-only: a correction is a new row that amends the old
one.

### 2. Fold the name (`standardize/fold.py`, `name_key`)

NFKC, casefold, one space between Latin words, no space beside a CJK character,
no trailing punctuation: `白细胞 计数` → `白细胞计数`, `ＨＤＬ－Ｃ` → `hdl-c`. It
does not translate, strip specimen words or expand abbreviations; those are
coding decisions and are recorded as such. Every writer and reader uses this
one function, because a second fold that differed by one rule would split one
series into two.

### 3. Type the value (`standardize/parse.py`, `parse_value`)

A value is a `quantity` (always with a number), `ordinal` (`++`), `nominal`
(`阴性`), `narrative` or `absent`. A comparator is kept apart (`<0.5` is 0.5 and
`<`), the unit is normalized to UCUM by `mirobody.kernel.units`, and a unit printed
inside the value cell still counts as the printed unit. `120/80` stays
narrative: it is two readings the extractor should split, not a 120.

### 4. Reject the impossible (`kernel/quality.py`)

`time_gate` rejects a reading with no start, an end before its start, an
implausibly long interval or a time more than a day in the future;
`value_gate` rejects a non-finite number and a percentage outside 0–100. A
rejected draft is counted by reason in the `Report`. Nothing is defaulted: a
missing time is never today.

### 5. Code it (`standardize/code.py`, `code`)

`observations.coding_for` picks the vocabulary by kind: a complaint or a
diagnosis goes to ICPC-3 (`standardize/icpc3.py`), a note is never coded, and
a measurement goes to `code()`, which asks in this order of authority:

1. **A confirmed alias** (`th_coding_alias`), the person's own before a global
   one. It names the analyte; a printed unit may still pick that analyte's
   mass or moles sibling.
2. **The device catalogue**, for a device batch only. Its vendor names are
   ordinary words (`cholesterol` is dietary intake there), so a typed name
   never consults it.
3. **A name its section's heading scopes** (`standardize/panels.py`, rows in
   `res/loinc/panel_terms.tsv`). `HR`, `RV5` and `SV1` printed under `心电图`
   or `ECG` are a heart rate and two lead amplitudes, and an eye biometer's
   `K1`, `K2` and `ΔD` under `角膜曲率` or `Keratometry` are the cornea's
   power and cylinder on the eye the heading names (with no single eye
   named they need input); with no such heading they fall through,
   because an abbreviation alone is nobody's guess. The
   heading is the row's `panel_text`, which the file extraction fills from
   the section a row was printed under. The printed unit is checked against
   the code as the resolver checks its own: `RV5 18 mm` needs input.
4. **The lexical resolver**, `kernel.resolver.resolve_reading`, whose only accepted
   method is `lexical`.

Inside the resolver (`kernel/resolver.py`):

- **Deliberate non-answers refuse, and say why.** A term whose target in
  `resolver_overrides.tsv` starts with `!` is refused, and the target is the
  refusal's `reason_kind`: `!category` (`血脂`, `lipid panel`), `!condition`
  (`发烧`), `!ambiguous` (`KET` with no urine heading), `!uncoded` (`BMR`),
  `!not_reading` (`姓名`, `单位`, `Specimen ID`, a scanner's `FR`). Every
  surface variant is checked, so `lipid_panel` cannot walk around the block.
  The upload path drops a row whose name is `!not_reading`, so the same list
  decides both.
- **A code about someone else is no answer.** A name that reaches a person's
  name, address, telephone or link (PROPERTY `Pn`, `Addr`, `Tele`,
  `EmailAddr`, `URI`), the room, the community's air or the clinician (SYSTEM
  `Room`, `^Community`, `Provider`), or which device took a reading (a device
  SYSTEM with a `Type` or `ID` PROPERTY) is refused as `not_reading`, the code
  kept as `rejected_code`. `Name` reached 19132-0, *Mother's name*. Unlike a
  listed name, the upload keeps such a row uncoded: a misread analyte can land
  there too.
- **Candidate keys, most specific first.** The alias-table hop comes before
  the index: `resolver_overrides.tsv` and `aliases_src/zh_curated.tsv` and
  `zh.tsv` are statements that one term means one concept, while an index hit
  is every LOINC row sharing a surface string. Then surface variants
  (full-width forms, dash shapes, `snake_case`: `lexical.surface_variants`). A
  trailing abbreviation is stripped only when it repeats the stem
  (`总胆固醇 TC`) and kept when it adds a specimen or a qualifier
  (`Protein CSF`, `Glucose OGTT`, `胆固醇 HDL`), so those stay unresolved
  rather than quietly answering the code of the stem alone. Measure words (`计数`,
  `count`) are dropped last, so they can only turn a miss into a hit; a fraction
  word (`比率` after a cell name, `百分率`) is respelled `百分比` just before them.
- **What a report prints around the name comes off first.**
  `尿酸(UA)测定` and `γ-谷氨酰基转移酶*` are the name followed by the assay word
  or a flag; `★凝血酶时间` and `24.血小板压积` lead with a mark or a row number.
  A leading mark or numbered row, and a trailing `测定`, `检测`, `*`, `↑` or `↓`, are stripped before the
  index is asked, and the rest is answered as the bare name would be, the
  blocks and the rule below included (`lexical.strip_report_marks`). `检测`
  is also the general word for testing, and a heading takes it as often as an
  analyte does (`心血管检测`, `实验室检测`), so a name ending in it answers
  only when what is left is a name and its own abbreviation that agree
  (`尿酸(UA)检测`, `钾K检测`) or when a row names the whole printed spelling
  (`肌酐检测`). `定性` and `定量` are never stripped: they say which test it is.
- **A name that says when its sample was drawn is read as the analyte plus
  the draw.** LOINC keeps fasting, a meal, a challenge's timed draws and a
  drug's trough or peak in the COMPONENT (`insulin^post CFst`,
  `glucose^2H post XXX challenge`), so only spellings written out whole used
  to resolve: `空腹血糖` did, through about thirty rows, and `空腹C肽` did not.
  `lexical.split_timing` reads the draw (`空腹`, `餐后2小时`, `(120min)`,
  `2 hour`, `谷浓度`, `trough`), the analyte is resolved on its own, and the
  answer is its sibling for that draw: same scale and time, the same property
  first, the venipuncture specimens standing in for each other. A trough or
  peak is a level, so any concentration will do. With no sibling the name
  refuses with `reason_kind: timing` and never answers the plain code, which
  is where `胰岛素(120min)` used to land. A row written for the exact name
  wins; `test_engine_coverage_timing.py` checks that the rule never answers a
  row's name with another code.
- **`Name (abbreviation)` must agree.** Both halves are resolved. One analyte:
  the stem wins (`空腹血糖(GLU)` → 1558-6). Two analytes: refused, with both
  codes named so a person can choose (`血糖(HbA1c)` gives 2339-0 and 4548-4).
  A chemical symbol after its element (`钾K`, `钠Na`) agrees with it and is
  never read alone; `K` by itself answers nothing.
  Bare `IgG`, `IgM`, and `IgE` identify total immunoglobulins when printed
  alone. In a split name they act as class markers. `H. pylori (IgG)` can
  resolve to the named antibody, and `IgG (Toxoplasma)` stays uncoded.
- **Picking among postings** (`_pick`): LOINC's `COMMON_TEST_RANK`, plain
  serum, plasma or blood over cord or capillary specimens, and an exact
  `COMPONENT` match, unless it would turn a patient measurement into an organ
  or a device (`weight` must not become stone weight).
- **The reading picks the variant** (`variant_for_reading`). LOINC codes the
  PROPERTY and SCALE into the identity, so the unit's property family and the
  value's kind select the sibling with the same full `COMPONENT` and specimen,
  method-less first. The outcomes:

| Outcome | Example | Result |
| --- | --- | --- |
| `agreed` | `LDL Cholesterol 101 mg/dL` | 13457-7, as the name gave |
| `switched` | `LDL-C 2.48 mmol/L` | 22748-8 (moles); the name alone gave 13457-7 |
| `switched` | `尿糖 阴性` | 2349-9 (presence, `Ord`); the name alone gave 2350-7 (`Qn`) |
| `unit-unrecognized` | `glucose 5.6 mmol/xyz` | the name's code, marked unit not recognized |
| `axis-conflict` | `albumin 30 mg/24h` | no code: the unit fits albumin only in urine, and a unit may pick the property, never the specimen |

**How a printed line varies, and what each kind may change.** A rule is
written for one kind of variation, and the kind decides what the rule is
allowed to do. A variation in how a name is *written* is folded away. A word
that says *what* was measured (a specimen, a draw, a measure word, a scale)
constrains the code. A unit is
handled the same way, with one more line: a different spelling of the same
unit is repaired, a different unit of the same dimension converts, and a unit
of another property picks another code.

| Kind | Printed | What the rule may do | Where |
| --- | --- | --- | --- |
| Print noise | `游离甲状 腺素`, `★凝血酶时间`, `24.血小板压积`, `尿酸(UA)测定*` | fold it away; the name is unchanged | `lexical.join_cjk_spaces`, `strip_report_marks` |
| Script and letter | `白細胞`, `ＨＤＬ－Ｃ`, `a-淀粉酶` | fold to the index's script (Traditional to Simplified, full width, a Latin a/b/r for α/β/γ before a Chinese character) | `lexical.surface_variants`, `latin_greek_head` |
| Measure word | `中性粒细胞比率`, `单核细胞百分率`, `淋巴细胞数目` | a fraction word is respelled `百分比`, so it answers the fraction with no unit; a count word is dropped and the unit picks the count code | `lexical.measure_synonyms`, `measure_stems` |
| Measurement ending | `Hemoglobin level`, `Serum creatinine concentration` | after a plain miss, retry without the ending and carry forward any refusal. `concentration` requires a concentration property, and a recognized specimen prefix constrains the code | `lexical.split_measure_ending`, `OfflineResolver._resolve_name` |
| Specimen word | `血清促甲状腺激素`, `尿肌酐`, `serum glucose` | answer the analyte, then keep the code only in that specimen, switching to its sibling there; none in that specimen, no answer from this rule | `lexical.split_specimen_prefix`, `OfflineResolver._resolve_specimen_prefix` |
| Specimen after a comma | `Creatinine, Serum`, `Glucose, Plasma`, `Creatinine, Blood level` | require the printed specimen, including before `level` or `concentration`. A matching whole name or a specimen sibling answers | `lexical.split_specimen_suffix`, `OfflineResolver._resolve_specimen_suffix` |
| Draw | `空腹C肽`, `胰岛素(120min)` | the analyte's sibling for that draw, or a refusal | `lexical.split_timing` |
| Scale word | `定性`, `定量` | never stripped; the value's kind and the scale gate decide | `code()` |
| Name and abbreviation | `空腹血糖(GLU)`, `癌胚抗原CEA` | answer only when the two halves agree | `_resolve_seam` |
| Vocabulary | `癌胚抗原`, `胆碱脂酶`, `大型血小板比率` | one reviewed row per spelling, its target the code's own long name | `resolver_overrides.tsv` |
| Context only | `比重`, `HR` | answer only under the section heading that says what it is | `panel_terms.tsv` |
| Unit spelling | `mmol/1`, `mlU/ml`, `X10^9/L`, `S`, `/LP` | repair to the unit the tables know, kept only when the repair parses | `units.normalize_unit`, `kernel/units/tokens.py` |
| Unit of the same dimension | `mg/dL` against `g/L` | convert the value; the code stays | `units.convert` |
| Unit of another property | `mmol/L` against `mg/dL`, `%` against `10^9/L` | pick the sibling code; the value converts only through a molar mass (#382) | `variant_for_reading` |

Measured on the 3,972 distinct lines of MedRepBench's Chinese lab reports
(6,099 printed readings): the print, letter, measure-word and specimen rules
with the vocabulary rows took coded readings from 53.8% to 59.8%, and unit
spelling took recognized units from 86.2% to 90.7%. On the 7,354-case
resolver benchmark two answers changed, both to the expected code.

Back in `code()`, two last gates: a number is not filed under an ordinal code,
and a quantity with no usable unit is not filed under an analyte whose codes
differ by unit (`FPG 4.76` waits for mg/dL or mmol/L).

Every reading ends with one outcome, written to `th_coding_current`,
`th_coding_history` and `th_coding_decision` beside the row:

| Outcome | Reasons |
| --- | --- |
| `coded` | the code, its series, the vocabulary release, the rule, and the evidence (`name`, `property`, `scale`, `alias`) |
| `needs-input` | `engine:no-match`, `name:ambiguous`, `side:unstated`, `unit:conflict`, `value:conflict` (the value contradicts the code: a culture or detection result against an allergen antibody), `unit:missing`, `unit:unrecognized`, `scale:<kind>-vs-<scale>` |
| `refused` | `engine:refused` (a category, or a name that is not a reading of the person), `engine:uncoded` (a real measurement LOINC has no code for, such as `HPV 81`), `alias:not-standard`, a note |

The `decision_id` is a hash of the folded name, the unit, the value kind, the
release and the rule, so two readings that fold the same share one decision,
and a recode under a newer release is a replay of `code()` over the frozen
extraction.

The library returns the same decision without a database, as a FHIR R4
Observation: the printed name stays in `code.text`, the coding is present only
when the resolver answered, and an extension records how
(`standardize/observation.py`, `standardize_reading("LDL-C", "2.48", "mmol/L")`):

```json
{
  "resourceType": "Observation",
  "status": "final",
  "code": {
    "text": "LDL-C",
    "coding": [{"system": "http://loinc.org", "code": "22748-8",
                "display": "Cholesterol in LDL [Moles/volume] in Serum or Plasma"}]
  },
  "valueQuantity": {"value": 2.48, "unit": "mmol/L",
                    "system": "http://unitsofmeasure.org", "code": "mmol/L"},
  "extension": [{
    "url": "https://mirobody.ai/fhir/StructureDefinition/coding-decision",
    "extension": [
      {"url": "method", "valueString": "lexical"},
      {"url": "evidence", "valueString": "name"},
      {"url": "evidence", "valueString": "property"},
      {"url": "evidence", "valueString": "scale"},
      {"url": "property", "valueString": "SCnc"},
      {"url": "scale", "valueString": "Qn"},
      {"url": "system", "valueString": "Ser/Plas"},
      {"url": "unitRecognized", "valueBoolean": true},
      {"url": "bundle", "valueString": "loinc-2.83+2026.12.15-ec3372e434ed"},
      {"url": "rejectedCode", "valueString": "13457-7"},
      {"url": "rejectedReason", "valueString": "the name alone gives 13457-7 (MCnc/Qn)"}
    ]
  }]
}
```

A reading with no coding says why. `reasonKind` is the word a program
branches on: `category` (ask for one test), `condition` (a symptom or a
diagnosis, coded in ICPC-3), `ambiguous` (a unit or the report's section
decides), `uncoded` (LOINC has no code for it), `timing` (no code for that
draw), `not_reading` (a header, an identifier, a device's setting or the
room's air, not a measurement of the person), `unit_conflict`, `side` (one
code per side of the body and no side printed) or `unknown` (a spelling to
report). The sentence is in `rejectedReason` when a code was set aside,
otherwise in `reason`: `血脂` is "a
category or several tests in one name", an unknown spelling "not in the
lexical index". `resolve_indicator` returns both, as `reason_kind` and
`reason`, on each unresolved name.

### 6. File it into a series (`standardize/series.py`, `units.canonicalize`)

A LOINC code is narrower than what a chart may plot together, so the series
key folds two axes:

    series_id = loinc:COMPONENT|SYSTEM|TIME|SCALE|dim(PROPERTY)

METHOD is rolled up and mass and molar PROPERTY fold to one dimension, the rule
LOINC's own groups (LG55-6, LG100-4) follow. 22748-8 and 13457-7 are both
`loinc:cholesterol.in ldl|Ser/Plas|Pt|Qn|QCnc`. The values agree through a
molar mass of the analyte the code measures (`res/molar/analytes.tsv`, found by
code through `res/molar/codes.tsv`, #382): 2.48 mmol/L is 0.00248 mol/L,
96 mg/dL is 0.002483 mol/L and 101 mg/dL is 0.002612 mol/L. Each row also
stores that pair beside the printed value, which the day election reads and
`mirobody recode` refreshes when the unit rules change. An uncoded reading has a series too,
`local:<name_key>|<unit>`, which never merges with another name.

### 7. Read it back (`collect/query.py`)

The catalogue lists series, not printed names, and every view answers a
series in ONE unit, decided by the vocabulary and the reader, never by the
person's own reports (#390, `standardize/unit_spec.py`). A series' reference
unit is the first example unit of its member LOINC ranks most commonly ordered
(`res/loinc/common_test_rank.tsv`): glucose mg/dL, hemoglobin g/dL, body
weight [lb_av]. The reader sees it through the profile of the request's
language: `us` for English, `si` for Simplified Chinese, Russian and SI-region
English (glucose mmol/L, hemoglobin g/L, weight kg), `metric` for every other
language (mg/dL, kg, cm), and `reference` for an MCP client. The label is the
person's own spelling of that unit when one of their reports printed it
(`bpm`, not `/min`). A reading printed in another unit is converted from its
printed number by today's rules, as an exact fraction applied in SQL
`numeric`, written with the significant figures its report printed (three at
least), its range with it, and named by the code of the unit it is now in:
212 mg/dL with `<200` read in mmol/L is 5.48 mmol/L with `<5.17`, coded
14647-2. Statistics, buckets, trends and bands all read that one number, so
69.2 kg read in pounds is 153 in a raw row and as the mean of its day. A
series none of whose readings convert to that unit keeps the person's unit,
and an uncoded series is read in the unit its readings print most often. What the
report printed rides beside it as `printed`, for the places that show a
source (the drawer's source column, a chart tooltip, an export), and never in
what the model reads. A reading whose unit does not convert (albumin in g/L
and umol/L, with no molar mass; an enzyme printed in IU/L beside the same
enzyme in U/L, an international unit being an arbitrary unit in UCUM) keeps
its own unit, is marked `unit_differs` and is counted by no statistic.
Answers cite the rows they rest on ([answers.md](answers.md),
`kernel/citations.py`).

A coded row is named by LOINC's long common name, `indicator`, which is also
what a caller selects it by. That name is a key, not something to read:
`Hemoglobin [Mass/volume] in Blood`. So every coded row also gets, from
`standardize/names.py` and in the request's language (`X-Language` or
`Accept-Language`), `label`, the name a person reads, and on a catalogue row
`facets`, what the code measures, one axis per entry: specimen, property, and
timing or method when the code has them. Hemoglobin is `血红蛋白` with
`{"specimen": "全血", "property": "质量浓度"}` for a Chinese request and
`Hemoglobin, Blood` with `{"specimen": "Blood", "property": "Mass Concentration"}`
for an English one. The facets are LOINC's own Parts, so they say what the long
name says without its brackets; a placeholder axis (a point in time, an
unspecified specimen) is left out.

A Chinese `label` comes from our translation of 17,505 codes LOINC ranks as
commonly ordered (低密度脂蛋白胆固醇, 凝血酶原时间（PT）, 尿隐血), then from a
translated code in the same series by the same method (the mmol/L fasting
glucose a Chinese report codes to, 14771-0, is unranked; its mg/dL sibling is
空腹血糖, and so is it), then from the catalogue's own Chinese label where the
catalogue names the series one way only, then from the Chinese consumer name
the code shares with a translated one (LOINC gives many codes one consumer
name: `Albumin, Urine` is 白蛋白，尿液), and last from its reviewed component,
qualifier in brackets (心率（静息）). Any other language gets LOINC's English
ConsumerName, verbatim; a code without one (LOINC has none for vital signs)
gets no `label`, and its long name is already plain. An uncoded row keeps its
printed name and gets neither field. The journal (`GET /api/v1/journal` and the
answers of the `POST`s that log to it) gives an entry coded to LOINC the same
`label`. An entry coded to ICPC-3 gets none in any language and keeps WONCA's
English preferred term: there is no Chinese ICPC-3 to take a name from, and its
CC BY-ND licence forbids writing one (`res/icpc3/icpc3.NOTICE`). LOINC's own zh-CN variant translates only
the Parts, so the Parts were reviewed one by one against it and the two name
columns it leaves empty were filled; the translated long names go back to
LOINC and are not shown. Nothing is stored: a better translation names every
past reading. A translation of LOINC belongs to Regenstrief under section 12
of the LOINC licence and goes back to them (`res/loinc/zh_CN.NOTICE`,
`standardize_build/loinc_names.py --submission`).

### 8. Change your mind

`observations.confirm_alias` (the API is `POST /api/v1/health-indicators/confirm-code`,
[file-processing.md](file-processing.md)) records what a printed name means
and recodes every row that carries it. `mirobody recode` replays step 5 over
stored readings after an upgrade. Either way the row itself never changes; a
history row records the old coding and the cause.

## What the layer provides

Standardization here is not a lookup table but a complete terminology-normalization system:

- **65,841 codes**, cut from LOINC 2.83 by one rule in one pass: laboratory
  and clinical observations, narrative and document scales dropped, panels
  kept for the laboratory and vital-sign subclasses. **1,059,621 folded
  designations** point at them, from the component, the long and short names,
  the related names, the display and consumer names and the 21 linguistic
  variants the release ships (`res/loinc/fhir_loinc_bundle.NOTICE`).
- **English first, Chinese beside it.** 22,578 Chinese aliases plus this
  project's own curated rows sit in front of the index, so `hemoglobin`,
  `血红蛋白` and `血紅素` all land on LOINC 718-7. The other languages resolve
  through what LOINC itself publishes, since its 21 LinguisticVariants are
  inputs to the alias index, rather than through files of our own: the
  Japanese one was a UMLS derivation, and the five machine-derived ones
  (de·es·fr·ko·ru) could not be traced to the variants they claimed. Both are
  gone; see `LICENSE-3RD-PARTY`.
- **繁體中文 is two problems, handled as two.** Script folding is mechanical
  (a shipped 3,336-character zh-Hant → zh-Hans table); vocabulary is not — Taiwan
  usage picks different words, and folding `血紅素` yields the HbA1c code. Those
  terms are curated under their Traditional spelling, and a curated row always
  beats a fold.
- **Units** normalized against 346 UCUM units over 60 PROPERTY families,
  with dimensional analysis, a molar-mass bridge keyed by analyte (166 of
  them, reached from 4,156 LOINC codes), and an
  explicit refusal for `%` vs `10*9/L`. A unit is read as UCUM writes it: an
  annotation (`{ratio}`, the `{creat}` of `mg/g{creat}`) is the unit 1,
  `mg/(24.h)` is a mass per 24 hours, and an arbitrary unit such as `[IU]`
  converts only to itself, never to the enzyme unit `U` or to katal.
  902 catalogue members cover device and laboratory indicators. The
  UCUM specification ships beside the tables (`res/ucum/ucum-essence.xml`,
  2.2, unmodified), and a gate requires every unit they name to be one UCUM
  defines and every conversion factor to equal UCUM's.
- **Complaints and diagnoses on ICPC-3.** `resolve_symptom("头疼")` gives
  `NS01`, `resolve_condition("高血压")` gives `KD73`: 1,218 ICPC-3 codes (the S
  and D components), shipped verbatim, reached through English, Chinese,
  Japanese and Russian spellings we wrote (繁體中文 through the same fold, with
  Taiwan words such as 氣喘 curated under their own spelling). The two are
  separate indexes so a complaint never lands on a diagnosis, and both abstain
  with a reason rather than guess. Measured on 200 Chinese and English
  complaints from real consultation texts, the gold labels set by three
  independent model annotators (three different models, blind to the
  resolver): no wrong code on 142 scorable symptoms, and a code for one in
  five; the rest abstain. The Japanese and Russian surfaces are newer and have
  not been measured that way yet.
- **Everything here is lexical, and abstaining is the ceiling we keep.** A term
  the vocabulary does not know returns `unresolved`, not a nearest neighbour.
  1.4.x shipped an opt-in cosine-recall tier beside this one; 1.5.0 deleted it.
  It could not abstain — for a term it had never seen it returned its nearest
  neighbour with the confidence of a correct answer, and measured on the LOINC
  matrix, nonsense scored 0.78 while genuine names went as low as 0.56, so no
  threshold separated them. It also never ran: the matrix was 108,248 rows ×
  1024 dims, specific to one (provider, model) pair, and was never published,
  so `get_index()` returned `None` in a wheel install and in a source tree
  alike. An opt-in nobody could opt into, in front of an answer we would not
  have trusted. If you want better recall, the honest lever is a curated row in
  `res/loinc/resolver_overrides.tsv`.
- **We measure the claim instead of asserting it.**
  [`test_engine_coverage.py`](../mirobody/tests/test_engine_coverage.py) scores the offline
  resolver against the panels an ordinary checkup includes, written the way a report
  prints them, in English, 简体中文, 繁體中文, 日本語, Russian, Estonian and Turkish, plus
  the wearable vocabulary the platform API teaches. **803/803 today; it scored 32/94 the day it
  was written.** It grades *clinical* correctness: answering `血红蛋白` with the
  HbA1c code is a failure, and `血脂` is required to resolve to nothing.

```bash
pytest mirobody/tests/test_engine_coverage.py -s   # offline, about a second
```

### Nothing embeds at runtime

`mirobody.kernel.bundle` exposes the vocabulary to build-time tools, so you can embed
the LOINC rows with your own model if you want a recall index of your own, but
neither `resolve()` nor the app reads one. A question about a person's own
readings goes through `query_health_indicators`, which ranks that person's
series (their printed names, and the LOINC display names and codes stored
beside each reading) lexically and falls back to the offline resolver's code.
No embedding provider is needed anywhere on that path.

### Which LOINC, and what it does and does not cover

The shipped bundle is cut from **LOINC 2.83**, and the package says so at
runtime rather than in a comment that can drift:

```python
>>> import mirobody; mirobody.BUNDLE_VERSION
'loinc-2.83+2026.12.15-ec3372e434ed'
```

The release, the cut date, and a digest over the bundle's own members — so a
build-time consumer of the vocabulary and a runtime `pip` pin can be asserted
to be the same corpus, which the package version alone never told you.
[LOINC's licence](https://loinc.org/license/) requires every copy to carry the
version number; `res/loinc/fhir_loinc_bundle.NOTICE` does, and
`scripts/stamp_bundle_version.py --check` keeps the stamp honest.

**What the cut contains.** 65,841 of the 99,737 ACTIVE codes in 2.83, chosen
by rule rather than by hand (`standardize_build/loinc_cut.py`). The question
for every code is whether it can carry one result about a person: CLASSTYPE
laboratory or clinical; CLASS families that never hold a reading dropped
(surveys, documents, administrative); the eye, obstetric, audiology,
cell-marker, imaging, neonatal, genetics, GI and specimen families kept for
the codes that take a value (not their orders, dates, spectacle
prescriptions, specimen paperwork and quality flags, instrument settings,
values computed from other measurements, laboratory stimulations or exam
doses); SCALE_TYP `Doc`, `Nar`,
`-`, `Set` and `Multi` dropped; physical-exam classes kept only at `Qn` or
`Ord`; panels kept for the laboratory subclasses plus the vital-sign and
personal-record ones; a test on a donated blood product unit, a volume
transfused and a device's inventory attribute dropped. A code's left, right
and unsided siblings are kept together or not at all, and the build fails
otherwise. Rows are dropped, never edited, which is what the
[licence](https://loinc.org/license/) section 3 requires; the 155 rows carrying
someone else's copyright notice are dropped rather than reproduced.

The 2026-09-20 cut dropped those nine families whole (63,416 codes), and the
benchmark it was measured on has no case from any of them, so the loss did
not show until an eye report did (#449): it had no code for either eye's
axial length or pressure, for a CD4 count, a DXA T-score or fetal biometry.
Taken back whole, the same families moved names the benchmark does not
hold either: a fetal weight computed from four measurements answered `头围`,
a CD4 stimulation ratio `TNF-α`. The cut now drops such codes, and
`standardize_build/answer_snapshot.tsv` records what each of 40,640
vocabulary names answers (every alias and override row, every reviewed
Chinese display name, the long name of every top-5,000 code), so a cut or
an alias row that moves one fails `test_answer_snapshot.py` and shows in
review as a diff of that file.

1.4.x stayed on 2.82 for a reason that no longer exists: the axis table and the
corpus were built from different sources and joined through a folded
`LONG_COMMON_NAME`, so a release that renamed 2,842 of those names broke 3,486
links. The 1.5.0 bundle is cut from one release in one pass, so there is no
join to break. Two things follow that could not before — the axis table now
carries `TIME_ASPCT`, without which a spot urine protein and a 24-hour
collection share one series key, and it carries `CLASS`, which retires a
10,045-line gate file that had to be regenerated by hand.

**Measured, on 7,354 real report spellings.** On the 6,992 whose expected code
is inside the cut, coverage is 0.951 and the wrong-rate 0.025. The other 362
expect a code the cut drops (330: narrative, document or exam finding), one
2.83 retired (24), or no code at all (8); the resolver abstains on 273 of them
instead of answering, which is the point of the cut and not a regression. The
DISCOURAGED and DEPRECATED codes 1.4.x could still answer with are gone with
the `STATUS` gate.

**LOINC covers more of the wearable world than people expect.** It is not only
lab panels: `BDYWGT.*` codes body composition (`101685-6` body bone mass,
`73964-9` body muscle mass, `101684-9` percentage of body water), `HRTRATE.*`
distinguishes resting heart rate (`40443-4`) from a spot reading, and there are
codes for step counts (`41950-7`), sleep stages (`93831-6` deep, `93830-8`
light), HRV SDNN (`112429-6`), VO₂ peak and elevation climbed. Where it stops
is vendor composites — Garmin's Body Battery and stress score have no code,
correctly, because they are one company's formula rather than a measurement.

**Coverage of a vocabulary is not the same as recall on it**, and the gap is
ours, not LOINC's: `Body bone mass` resolves to `101685-6` here, while the
Chinese `骨量` resolves to nothing, because no alias routes it.
That is what [`res/loinc/resolver_overrides.tsv`](../mirobody/res/loinc/resolver_overrides.tsv)
is for — a row written by a person beats a surface match in the index, every
time.

→ [loinc.org](https://loinc.org/) · [licence](https://loinc.org/license/) ·
[release notes](https://loinc.org/kb/) · the download is free but requires an
account, which is why the derived bundle ships and the source release does not.

→ [Pipeline](pipeline.md) · [Walkthrough](walkthrough.md) ·
[Demo data](../demo/README.md)

---

