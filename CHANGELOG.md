## Unreleased

### Fixed

- **A result printed without the zero before its point keeps its value.**
  `numerals.DIGITS` needed a digit before the point, so the value-anywhere
  fallback of `parse_value_unit` took the digits after it and dropped the
  point, the sign and the comparator: `.5 mg/dL` was stored as 5.0,
  `<.01 ng/mL` as 1.0, `-.5 mmol/L` as plus 5.0. It dropped a typographic
  minus the same way, so a base excess printed `−2.5 mmol/L` was plus 2.5.
  With the unit in its own column these values were text with no number,
  and a range such as `.5-1.5`, `<.5` or `−2.0–2.0` was no range. How to
  tell: `standardize.parse_value("<.01 ng/mL")` gives `<` 0.01 ng/mL,
  `parse_value("−2.5", "mmol/L")` gives -2.5, `parse_range(".5-1.5")` gives
  `(0.5, 1.5)`, and `parse_value_unit("No.5 mg")` gives no value.

## 1.6.7

### Security

- **An OAuth client's redirect URI could run script in this origin.**
  `/oauth/register` answers anyone and stored each `redirect_uris` entry as
  given, and `/oauth/authorize` only compared the request's `redirect_uri`
  with what was stored. A client registered with
  `javascript:alert(document.domain)//` could send a person a genuine
  authorization link; once they signed in at `/mcplogin`, the server answered
  `location: javascript:…//?code=…`, the web client assigned it to
  `window.location.href`, and the script ran in this origin, where it could
  read the session token from localStorage. Registration now refuses, with
  RFC 7591's `invalid_redirect_uri`, a URI that is not https, http to a
  loopback host, or an app's own scheme, or that carries a fragment;
  `javascript:`, `data:`, `vbscript:`, `file:`, `blob:` and `about:` are
  refused by name, and Cursor's `cursor://` fallback still registers. Plain
  http to any other host is refused too, which is the MCP authorization
  spec's "localhost or HTTPS": a client that registered `http://lan-host/cb`
  must use https or a loopback address. `/oauth/authorize` applies the same
  rule to clients stored earlier, so a store that already holds such a client
  needs no clean-up. The bundled web client checks the scheme as well before
  it follows a location, and goes to the data page instead. How to tell:
  registering
  `{"redirect_uris": ["javascript:alert(1)//"]}` answers 400
  `invalid_redirect_uri` (it answered 201), and
  `mirobody/tests/test_oauth_redirect_uris.py` checks both steps. Reported by
  Ugur Celik.
- **A conversation's history could hand out a link to another person's
  file.** Reading a conversation renews the links of the file
  messages in it, and it did so for any message whose content looked like
  one. A question is stored as typed, so a signed-in account could type one
  that named a file's storage key and read back a signed link to that file,
  whoever it belonged to, which then opened without an account for 24 hours.
  It took knowing the key, which carries a random part but can appear in a
  shared conversation. Only deployments that store files on S3 or Aliyun OSS
  were affected, from 1.0.60 to 1.6.6: the links of local storage go through
  `/files/`, which checks whose file it is. Now a text message gets no link,
  whatever it says, and file messages are renewed as before. How to tell: ask
  `{"files": [{"file_key": "uploads/x.pdf"}]}` and read `/api/history`; the
  question comes back as typed, with no `url_full` in its `content_dict`.

### Breaking

- **`kernel.query.HealthQuery.ranges_differ` takes series ids where it took a
  `Selection`.** An app with its own implementation changes that one method;
  `PostgresHealthQuery` is done. Its rows may also carry `record_days`, the
  first and last local day of the series over the whole record: the tool reads
  its note on what a named window leaves out from it, and leaves the note out
  without it. Why: the entry on long records below.

### Upgrade notes

- **No table changes; run `mirobody recode` once.** Upgrade a Docker install
  with `git pull` and `./deploy.sh`, with the same `COMPOSE_PROFILES` it was
  started with; it pulls `thetahealth4mirobody/mirobody:1.6.7`. A folder made
  with `mirobody init` upgrades as the quick start says: `docker pull
  thetahealth4mirobody/mirobody`, the same `init` again, `docker compose up
  -d`. The schema replay at start changes no table. Then `docker compose
  exec mirobody mirobody recode` (`mirobody recode` in a source install)
  codes the stored readings with this release's rules. Measured in a source
  install on a database that 1.6.6 from PyPI built, holding two 400-day Apple
  exports and sixteen lab readings written through `POST /api/data`: starting
  1.6.7 on it changed no row, the first run recoded seven of the lab readings
  and moved no daily figure or row count, and a second run changed nothing.
  The seven: an HCV RNA and a CMV DNA in copies/mL took the code of a count
  (#514), `Fibrinogen (FIB)` moved to 3255-7 and `High-sensitivity CRP` to
  30522-7 (#496), `Creatinine, Serum` and `Hemoglobin level` gained a code
  (#497), and `ACTH` in pg/mL moved from a cortisol challenge to 2141-0
  (#495). `recode` codes what is stored and reads no value or unit again: a
  number stored without its power of ten (#504), a unit 1.6.6 did not read
  (#498, #514) and a value stored as text stay as they are until the file is
  deleted and uploaded again.
- **Apple Health glucose in mmol/L: import the export again (#489).** On the
  same database, 1.6.6 had skipped the 90 glucose records of a 30-day export.
  Importing that file again with 1.6.7 stored them and added nothing else,
  and a third import added nothing.

### Changed

- **A `DASHSCOPE_API_KEY` reads documents with `qwen4-35b-a3b` (was
  `qwen3.8-flash`).** `qwen-utils` is the entry that reads a photo or a scan
  and extracts the readings, the report date and the title when DashScope is
  the key. The 1.6.5 change that moved DashScope's chat to `qwen4-max` left
  it on Qwen3.8, because DashScope serves no Qwen4 Flash; Qwen4's open-weight
  35B-A3B is the cheaper Qwen4 it does serve. On mirobody-gen's synthetic
  handwritten and Japanese pages, read through the upload path with thinking
  off as the entry sets it, it read as many rows right as `qwen3.8-flash`,
  as fast for an image and a little slower for an extraction, and DashScope
  lists it at 0.4 / 2.4 yuan per million input / output tokens in Beijing
  against 0.8 / 2.7. DashScope documents only `json_object` for it, yet every
  `json_schema` request answered to the schema; an entry that sees otherwise
  can say `response_format: json_object`. To keep the old model, set
  `DASHSCOPE_UTILS_MODEL=qwen3.8-flash`. How to tell: with only a DashScope
  key, `mirobody doctor` names `qwen-utils / qwen4-35b-a3b` for vision and
  text, and `mirobody doctor --probe` passes both (2026-12-21).

### Added

- **`query_health_indicators` can keep only the readings that are out of
  range (#480).** "Which of my lab results are outside the reference range"
  took the catalogue, then `view="latest"` with every name, then a table the
  model filtered by `flag` itself: 4 to 11 model rounds with a small model,
  and one answer listed a reading inside its own printed range. The new
  `flagged_only` works on `raw` and `latest`, before the 50-row cap, and with
  no names it reads the whole record, so the question is one call:
  `view="latest", flagged_only=true`. `latest` still means the most recent
  reading: an indicator back in range is left out, and `raw` lists the
  earlier ones. The answer says that an indicator it does not list may have
  been recorded with no range, and when nothing is flagged it names what it
  read. Other views say the filter was not applied. How to tell: ask an MCP
  client for that call on a record with one reading outside its printed
  range; it returns that row and no catalogue. Reported by @saltyfishtree.

### Fixed

- **A viral load in copies and a culture in CFU keep their number and unit
  (#514).** `copies/mL`, `cp/mL`, `拷贝/mL` and `CFU/mL` were not in the unit
  tables. With the unit in its own column the reading had no unit code, and
  `2000000 copies/mL` in one cell was stored as text. They read as `/mL` now,
  the count per volume `cells/uL` already is. `log10 copies/mL` stays without
  a unit. A power printed as a superscript apart from its number was glued to
  it: `2.5 10³ IU/mL` was 2.5103. It has no reading now, as `2.5 10^3 IU/mL`
  has none; `2.5×10³ IU/mL` is 2500 as before, and `450 10⁴/μL` is still 450
  `10*4/uL`. A test with one code for IU/mL and another for copies now takes
  the one its unit names: an HCV RNA in copies/mL is 20416-4 (it was 11011-4,
  the IU/mL code) and a CMV DNA 30247-1 (it was 72493-0). A reading already
  stored with one of these units in its own column moves to that code after
  `mirobody recode`; its unit code stays empty, and a reading stored as text
  keeps no number. Deleting the file and uploading it again stores the number
  and the unit. How to tell: `parse_value("2000000 copies/mL")` answers
  2000000.0 and `/mL`.

- **An argument an MCP call leaves out takes the tool's own default (#485).**
  `call_tool` started every call from the `{name: None}` list that
  `parse_function` builds, so a parameter the caller omitted was passed
  explicitly as `None`, which overrode the function's default. A tool a
  deployment adds, declared `limit: int = 200` and called over `/mcp` without
  `limit`, ran with `limit=None` and failed on the first `limit + 1`; the
  client was told only `<tool> failed (TypeError).`. Now only a parameter with
  no default of its own, and a name a declared `input_schema` names behind
  `**kwargs`, is seeded as `None`; the others take the function's default. The
  nine shipped tools were not affected: two read `None` the same as their `""`
  default and the other seven declare none. The chat agent was not affected
  either, since it passes only what the model sent. How to tell: calling a
  tool with a defaulted parameter left out returns the default, where it used
  to return `None`; `mirobody/tests/test_tool_default_arguments.py` checks this.
- **A tool answer with `data` and other keys reaches an MCP client whole
  (#486).** `_tool_result` sent `data` alone for any dict that had a `data`
  key, so `status`, `next_cursor` and `assumptions` were dropped from
  `content` and `structuredContent`: a truncated page read as complete, a
  client could not ask for the next page, and an empty `data` with its reason
  read as `[]`. Only the `{"success", "data"}` wrapper, where `data` is the
  whole answer, is now unwrapped; any other dict goes out whole, as a dict
  without a `data` key already did. The nine shipped tools are unchanged.
  How to tell: a tool answering `{"status": "partial", "data": [...],
  "next_cursor": "o:1"}` over `/mcp` returns all three keys in
  `structuredContent`.

- **A laboratory value printed as a power of ten was stored without the
  power (#504).** `1.811E4` IU/mL, a common way to print a viral load, was stored as
  1.811, `<2.00E+1` as `<2.0`, and `1.811E4` copies/ml as 1.811 with the unit
  `U`: the number ended before the `E`, and the `E` left over read as units
  (German *Einheit*). `1.8e4`, `2.61*10^4` and `2.61×10⁴` stored no number.
  The value parser now reads the power as part of the number (`E4`, `e4`,
  `E+04`, `×10^4`, `*10**4`, `×10⁴`), unless it belongs to a count unit:
  `5.2×10^9/L`, `5.2E+9/L`, and `5.2×10^9` beside a `/L` column are 5.2
  `10*9/L`. The same split misread some counts, now fixed: `5.2E+9/L` was 5.2
  `/L`, `450 10E4/uL` was 45010, `0.06 10E9/L 0.00-0.06` was 0.061, and an `E4`
  with no number before it was 4. A form
  with two readings stays text, never a number: `10E4`, `1.811 E4`,
  `2.61×104` (a lost superscript), `4.5E9` beside a `10^9/L` column.
  - A reference range is read the same way, beside its value: `<1.0×10^3` was
    a bound of 1.0, so 500 IU/mL beside it was flagged high. A bound in
    another count unit than the value is converted, and a range whose one
    power may cover either end or both (`1.0-5.0×10^3`) gives no bounds.
  - The check that a value is printed in its document reads powers too, so
    the 26100 a model writes for `2.61×10⁴` is confirmed and a bare 2.61 is
    marked unverified.
  - `POST /api/standardize` and `standardize_reading` now read a value with
    the parser the store uses. Both could answer another number than the row
    stored: the route joined value and unit into one string. With a unit the
    tables do not know, the route now answers the number with no unit code,
    as the store does, not null.
  - Rows stored before this keep their old number, and nothing reads them
    again by itself: importing the same file again skips the row, and
    `mirobody recode` codes the number that is stored. The printed text is
    stored beside the number, so they can be found: search `value_text` and
    `ref_text` of `v_observation` with
    `~* '[0-9] *(e[+-]?[0-9]|[x×*·] *10)'`, which also matches the counts that
    were right (`5.2×10^9/L`). Deleting the file and uploading it again stores
    the right number. `mirobody migrate-observations` reads a 1.4 row it has
    not moved yet with the new rule, and leaves one it has moved as it was.

  How to tell: `parse_value("1.811E4", "IU/mL").value_num` is 18110.0 (it was
  1.811), and `mirobody/tests/test_scientific_notation.py` holds every reader
  of a value to one table (2026-12-23).

- **Chat works at once after the database restarts.** The connections that keep
  a conversation's memory were not checked before use, so after a PostgreSQL
  restart as many messages failed with "The service hit an internal error" as
  there were connections open: four in a row on a test stack. Passkey sign-in
  and account changes did check theirs, one at a time with a growing wait, and
  renaming an account took 14.8 s. Both now replace every dead connection at
  the first one they meet. How to tell: chat, restart the `pg` container, chat
  again; `test_a_pool_survives_a_database_restart` (2026-12-28).
- **Common lab report labels now resolve to LOINC (#497).** Labels such as
  `Creatinine, Serum`, `Hemoglobin level`, `White cell count`, and `IgG`
  previously returned no code. The resolver now reads comma-separated
  specimens and terminal measurement words, and recognizes additional lipid,
  bilirubin, immunoglobulin, and random glucose spellings. `Random glucose`
  resolves to untimed blood glucose (`2339-0`), and `Random plasma glucose`
  resolves to untimed serum or plasma glucose (`2345-7`). To reproduce, run
  `resolve("Creatinine, Serum").loinc` and check for `2160-0`. Timing and
  units now preserve the printed specimen and concentration constraints, and
  labels with conflicting or repeated specimens stay unresolved. For example,
  `Glucose (Blood), Serum` stays unresolved, and both word orders of
  `Neutrophils, Blood concentration` report a unit conflict with `%`.
  `Inhaled oxygen concentration` with `%` and stool parasite tests using
  concentration keep their codes. `IgG (Serum)` resolves to `2465-3`, and
  `Creatinine, ſerum` resolves to the same code as `Creatinine, Serum`.

- **ACTH, PAC, PRA and MAP resolve to the measurements printed on the report
  (#495).** Short names could pick a cortisol challenge, para-aminobenzoate,
  an HLA antibody identifier or a ventilator reading. ACTH and PAC now resolve
  to corticotropin and aldosterone. The full name resolves plasma renin activity
  and mean arterial pressure. Bare PRA and MAP report both candidate codes
  when the reading lacks a distinguishing unit. To check, resolve `ACTH` with
  `pg/mL` (2141-0) or `pmol/L` (14674-6), `PRA` with `ng/mL/h` (2915-7)
  or `%` (45153-4), and `MAP` with `mmHg` (8478-0) or `cm[H2O]` (20056-8).
  `PRA` with `ng/mL` stays ambiguous, and the full activity name reports
  a unit conflict. Punctuation preserves the ambiguity rules, and qualifiers
  such as `PRA (Activity)` that identify neither test leave the choice open.
  The full name constrains MAP and PRA in either order: `Airway pressure (MAP)`
  and `MAP (Airway pressure)` at `12 mmHg` resolve to 20056-8, `MAP (arterial)`
  to 8478-0, and `Aldosterone (PRA)` keeps aldosterone (1763-2) instead of
  letting a `%` pick the HLA reading.
  `Adrenocorticotropin` and `Adrenocorticotrophic hormone` resolve to
  corticotropin in `pg/mL` (2141-0). `Cortisol 1 hr post ACTH` and
  `Cortisol 60 min post ACTH` both resolve to 26528-0.

- **Everyday spellings of units are read (#498).** `x10^3/uL`, `x10e9/L`,
  `thou/uL`, `K/cumm`, `Mg/dL`, `Mmol/L`, `mg/dl.`, `Kg`, `kgs`, `lbs.`, `Cm`,
  `KG/M2`, `mmHG`, `beats per minute`, `BPM`, `mL/min per 1.73 m2`,
  `mg/g Cr`, `ng/mL/hour`, `cm/second`, `ml/kg/min` and the like answered
  `None`, so the value was not converted and the code was picked without the
  unit. `1000/uL` answered `/uL`, a thousandth of the count, because the
  `1000` was taken for a value. `uU/mL` is now a unit of its own, beside
  `mU/L`; it does not convert to `u[IU]/mL`. A reading stored before this
  with one of these units keeps the empty unit code it was stored with, and
  `mirobody recode` does not fill it in: a glucose in `Mg/dL` still asks for
  its unit, and a count in `K/cumm` or a weight in `Kg` keeps its code with no
  converted value. Deleting the file and uploading it again stores the unit.
  How to tell: `mirobody/tests/test_unit_spellings.py` (2026-12-26).
- **An empty window with clock times no longer answers for the whole day.**
  `view=raw`, `minute` and `hour` take `start`/`end` with a time of day, and
  a call that found nothing named only the days: with a glucose out of range
  at 08:00, a question about 10:00 to 11:00 was answered "0 readings between
  2026-01-03 and 2026-01-03", and with `flagged_only` that none of that day's
  readings had a flag. The note now gives the times that were read, and with
  `flagged_only` says that a reading outside them was not checked. How to
  tell: ask `view=raw` for an hour that holds no reading, on a day that has
  one.

- **The readings tool no longer tells a model it has no reference ranges
  (#480).** Its description said not to use it "for general medical knowledge
  or reference ranges", so a model opened the person's original files for a
  range the `ref` column already carries and compared the values again. It now
  excludes only general medical knowledge, such as typical reference values,
  and says that `ref` is the printed range and `flag` already judges each
  reading against it. How to tell: the tool's description in `tools/list`.
- **Fibrinogen and high-sensitivity CRP spellings resolve consistently (#496).**
  Routine fibrinogen labels could split between the coagulation assay and a
  calculated blood result. Spelled-out high-sensitivity CRP labels could
  resolve as ordinary CRP or go unresolved. For example, `Fibrinogen (FIB)`
  at 3.1 g/L resolves to `3255-7` and `High-sensitivity CRP` at 0.5 mg/L
  resolves to `30522-7`. At 3.1 g/L, `Fibrinogen (calculated)` and
  `Fibrinogen (by calculation)` still resolve to `97016-0`.
  On a database deployment, `mirobody recode --user <id>` replays
  stored labels under the installed rules, including eligible fibrinogen
  rows formerly coded `97016-0` and high-sensitivity CRP rows formerly coded
  as ordinary CRP.
- **Garmin daily summaries keep their heart-rate curve (#490).** Map-shaped
  samples were dropped while daily totals were imported. Reprocessing a
  summary with a valid start time emits heart-rate points at the summary's
  start epoch plus each sample offset.
- **A cough that brings up phlegm is coded as a cough (#491).** `咳痰` and
  `coughing up phlegm` resolved to RS15, abnormal sputum, while `咳嗽` resolved
  to RS07, so one complaint became two symptoms in a record. ICPC-3 excludes
  "cough with sputum" from RS15 and lists "moist cough" under RS07. Phrases
  that name only the sputum (`痰多`, `phlegm`) stay on RS15. Entries already
  stored as RS15 for these two phrases change after `mirobody recode`. How to
  tell: `mirobody/tests/test_icpc3_productive_cough.py` holds both sides
  (2026-12-25).
- **Apple Health glucose in mmol/L is imported (#489).** HealthKit puts
  glucose's molar mass inside the unit, `mmol<180.1558800000541>/L`, and the
  Apple decoder skipped every record written that way, from `export.zip` and
  from the push endpoint alike. It now reads `mol<molar mass>` as `mol`; a unit
  it does not know is still skipped. People whose Apple Health holds glucose in
  mmol/L need to import again to get those readings. How to tell: a record of
  5.6 in that unit decodes to 100.9 mg/dL, the same as plain `mmol/L`
  (2026-12-25).
- **A tool a deployment adds reads as the signed-in account, whatever the
  model sends (#483).** The agent bound a tool's `user_info` with
  `functools.partial`, which only sets a default: a `user_info` among the
  model's arguments replaced it, so a plugin's tool that trusts
  `user_info["user_id"]` could be made to read another account's record.
  `user_info` was never in the schema the model sees, but nothing refused an
  argument the schema does not name. The agent now writes the caller over the
  model's arguments, as the MCP surface (`call_tool`) already did. A tool whose
  `user_info` has no type annotation is not given the caller on either surface;
  the agent now drops the model's value there too, where MCP refuses the call.
  The four shipped record tools were not affected, since a second `user_info`
  made them raise. It was reproduced with a constructed tool call; no model was
  asked to send one. A deployment that runs its own tools on the shipped
  agent should upgrade. How to tell:
  `mirobody/tests/test_tool_caller_identity.py` loads a tool for account 1,
  calls it with a `user_info` naming account 2, and gets account 1
  (2026-12-23).
- **The agent runs on Gemini 4 over an OpenAI-compatible endpoint (#475).** With an
  `llm_type: openai` or `openrouter` entry whose model is a Gemini 4 model,
  every agent request failed before the model answered. deepagents' `glob`
  and `grep` write their optional parameters as `anyOf: [{type: string},
  {type: null}]`, with no `type` of their own, and gemini-4-argon, -neon and
  -hydrogen refuse that ("schema didn't specify the schema type field"); a
  streamed request, which is what the agent sends, showed only `400
  openai_error`, and once a 120 s stall. When the model's name contains
  `gemini`, `ReasoningChatOpenAI` now sends such a parameter as its type plus
  `nullable: true`, the shape langchain-google-genai already sends on the
  native path, also where the null member is inside `items` or a nested
  property. Other models get the schemas as before, and the tools bound to
  the model are not changed. How to tell: the entry streams a tool call
  through the agent's whole tool set (checked on all three models and
  gemini-3.8-flash through one OpenAI-compatible gateway; OpenRouter and
  Google's own compatibility endpoint were not reached), and
  `mirobody/tests/test_gemini_tool_schemas.py` checks the request without a
  key.

- **Questions about a long record are answered several times faster.**
  `query_health_indicators` slowed down with every reading a wearable had ever
  sent. It read the whole catalogue to say which indicators have readings
  outside the dates asked for, matched the keywords twice, and sorted a
  series' whole history on disk to find its newest reading. It now reads only
  the indicators in the answer, matches once, and fetches the newest reading
  by its id. With 300,000 readings, "my latest heart rate" takes 0.24 s (was
  1.9 s), thirty days of heart rate as `stats` 0.19 s (was 1.6 s), all of it
  as a trend 0.40 s (was 1.5 s), one lab value as a trend 0.13 s (was 0.54 s)
  and the catalogue 0.29 s (was 0.98 s). On two synthetic records, 360
  combinations each of selection, window, view and filter gave the same rows
  and notes as before, except that of several readings at one instant the last
  one written is now always the latest; it could be any of them. The note also
  reaches an indicator it used to skip: the catalogue stops at 200 names, and
  a series sorted after them was cut by the dates without a word. How to tell:
  `test_a_dated_answer_reads_the_record_once_and_names_any_series_it_cuts` and
  `test_the_newest_reading_is_found_without_sorting_the_series` (2026-12-28).
- **A short series is no longer read with a long one's query plan.** After five
  uses PostgreSQL could keep one plan for every value, and a lab test with four
  results was found by scanning the whole record. Connections now set
  `plan_cache_mode=force_custom_plan`. How to tell: `SHOW plan_cache_mode` on
  the app's connection (2026-12-28).
- **A message no longer loads its conversation twice.** The first load only
  asked whether a question was waiting for an answer, and took longer the
  longer the conversation was. The checkpoint tables are now asked that
  directly. How to tell:
  `test_an_open_question_is_seen_without_loading_the_conversation`
  (2026-12-28).
- **Listing `/library/` no longer decrypts every document in it.** `ls`, and a
  read of one file, decrypted the text of up to 200 files. Only plain-text
  files, where a genotype export could hide, are opened to list them, and a
  read opens its own file. How to tell:
  `test_a_library_listing_decrypts_no_document` (2026-12-28).
- **A conversation in which the agent read photos opens quickly again (#494).**
  Each photo a tool returned was sent to the page and stored with the answer as
  base64, several MB apiece, which the page never draws as a photo. One stored
  answer of about 1 KB of text took over 30 MB, and opening its conversation
  took more than ten seconds. The page and the stored transcript now get the
  photo's type and `"omitted": true` in its place; the model still sees the
  photo unchanged. A conversation stored before this is read the same way:
  its rows keep their copies, and `/api/history` leaves them out, so one with
  six 3 MB photos answers with 0.01 MB where it sent 24. How to tell: ask
  about a photographed report, or open an old conversation about one, then
  read `/api/history` for that session; its `tool_result` has no `base64`.
  Found, and fixed for new conversations, by an outside contributor
  (2026-12-28).
- **A reopened conversation shows the photos and files the person sent.** A
  turn saved the question's words in `th_messages` and filed its attachments
  in `th_files`, and `/api/history` read only the first: once reopened, a
  question about a photo had neither the photo nor its name, though the file
  was still stored. The history now puts a `file` message ahead of each
  question that had attachments, read from `th_files`, so earlier
  conversations get theirs back too; the page already draws it. A file keeps
  the name it was sent under, and one the person deleted is not shown. Nor is
  one filed for a family member who has stopped sharing since, the rule
  opening the file already follows. A shared link does not carry them:
  whoever opens it gets what was said, not the documents. How to tell: attach
  a photo to a question, reload the conversation, and its thumbnail is above
  the question (2026-12-28).
- **Deleting the open conversation no longer freezes the dialog, and it stays
  deleted.** The confirmation waited until the next conversation had loaded,
  more than ten seconds for a large one, and the sidebar was refreshed only
  after that. The dialog now closes once the server has deleted it
  (thetahealth/mirobody-web#48, found and first fixed by an outside
  contributor), and the deleted row leaves the sidebar at the same moment
  instead of coming back while the next conversation loads. To check: delete
  the open conversation when the next one is long (2026-12-28).
- **The answer check misread a number with more than one comma, or with a
  comma and a point (#474).** `kernel.citations.numbers` took one comma per
  number, so `1,250,000` was 1250 and 0, the lakh grouping `2,50,000` was
  2.5 and 0, and `1,250.5` was 1250 without its fraction; `check` reported a
  correctly cited `1,250,000` as two unsupported numbers, 1250 and 0. Where
  no grouping is possible it read three digits after a comma as thousands
  (`0,125` as 125, `1234,567` as 1234567, `032,911` as 32911), so a decimal
  comma cited right was unsupported too. It now reads a comma by the rule
  `units.numerals` gives the value parser, still without importing it: the
  module stays stdlib-only for the benchmark and the training judge. On
  80,000 random comma-bearing numbers that have one reading, the two
  disagreed on 6,207 before and now disagree only on the 258 with a
  year-shaped run of digits, which the check leaves out on purpose. How to
  tell: `citations.numbers("1,250,000")` is `[1250000.0]` (it was
  `[1250.0, 0.0]`), and the five strict xfails in
  `mirobody/tests/test_printed_commas.py` that tracked the difference are
  gone. Contributed by @arun-khatua (#474).

- **A question about heart rate no longer brings back uric acid.**
  `query_health_indicators(keywords=["heart rate"])` matched a word anywhere
  in a name's letters, and `Urate` holds "rate". So did `carbohydrates`; and
  "AST" found `FastingBloodGlucose`, 体重 ("body") hepatitis B antibodies, and
  "ratio" every sleep duration. Such a name could take one of the 12 places,
  or keep the code lookup from running at all. A keyword's word now matches
  where a word of the name starts (`temp` in `bodyTemperature`), where a
  longer one ends if it has five letters or more (`albumin` in
  `Microalbumin`), or as an abbreviation behind one or two capitals (`BP` in
  `SBP`), and a number from its first digit (25 is not in `CA125`). Chinese
  words match as before. A name written in lower case with no break, such as
  `dailysteps`, is now found by its first word, or by a last word of five
  letters or more; no name in the catalogue is written that way. How to tell:
  `mirobody/tests/test_keyword_recall.py` (2026-12-28).

- **The keyword `BP` finds `24hSBP`, `avgSBP` and `dSBP` again (#523).** #507
  restricted the abbreviation rule in `kernel.query._occurs` to reject any
  letter before the one or two leading capitals, so lowercase prefixes from
  ambulatory blood pressure reports and device exports no longer matched. It
  now rejects only another capital (`(?<![A-Z])`), keeping `IGFBP` and
  `arrhythmiaAfibPercentage` excluded while matching camel-case and prefixed
  abbreviations. How to tell: `rank_catalog("BP", ["SBP", "24hSBP", "avgSBP",
  "dSBP", "IGFBP", "arrhythmiaAfibPercentage"])` returns `('24hSBP', 'SBP',
  'avgSBP', 'dSBP')` (`mirobody/tests/test_keyword_recall.py`).

## 1.6.6

### Breaking

- **One folder per stage, and the vocabulary moved into `kernel/`.** The
  README's ② Standardize row pointed at two places, `engine/` and
  `standardize/`, and the vocabulary sat beside them at the package's top
  level (`units/`, `lexical.py`, `zh_fold.py`, `value_scale.py`, `_bundle.py`,
  `_strtab.py`, `bundle.py`), so where a stage's code lived was a thing to
  learn rather than to see. Now ① is `collect/`, ② is `standardize/`, ③ is
  `agent/`, and all three build on `kernel/`, the library a `pip install
  mirobody` ships. The resolver and the vocabulary joined the kernel, which
  already imported `units` and `lexical`; `standardize_reading` joined
  `standardize/`; `parse_file`, which reads a document with a model, joined
  `documents/`. Nothing behaves differently. There are no forwarding modules,
  so the old paths raise `ModuleNotFoundError`:

  | Was | Is |
  | --- | --- |
  | `mirobody.engine` (`resolve`, `resolve_reading`, `get_resolver`, `Resolution`, `OfflineResolver`) | `mirobody.kernel.resolver`, or `from mirobody import resolve` as before |
  | `mirobody.engine.standardize_reading` | `mirobody.standardize.observation`, or `from mirobody import standardize_reading` |
  | `mirobody.engine.parse_file`, `parse_text`, `Reading` | `mirobody.documents.parse`, or `from mirobody import parse_file` |
  | `mirobody.units`, `mirobody.lexical`, `mirobody.zh_fold`, `mirobody.value_scale` | `mirobody.kernel.units`, `.lexical`, `.zh_fold`, `.value_scale` |
  | `mirobody.bundle` and `mirobody._bundle` | `mirobody.kernel.bundle`, one module; its `__all__` is the stable part |

  The top-level names (`mirobody.resolve`, `resolve_reading`,
  `standardize_reading`, `parse_file`, `BUNDLE_VERSION`) did not move, and
  are the imports to prefer. The library contracts now name one package,
  `mirobody.kernel`, and forbid it from importing `mirobody.standardize` as
  well as the other stages, so a module added to the kernel is checked
  without editing `pyproject.toml`. `standardize/` joins the contract that
  keeps the agent layer out. How to tell: `mirobody/` holds `kernel/`,
  `collect/`, `standardize/` and `agent/` and no `engine/`, and
  `lint-imports` reports no broken contract.
- **Code more than one stage uses is in `kernel/`, once.** After the stage
  folders, an import graph of the tree found ① and ③ still reaching into
  each other and into `utils/` for helpers that are no stage's own work:
  - ③'s request middleware validated a person's zone with
    `standardize.zone_for`;
  - the agent's file reader asked `documents.detect` which suffixes are
    documents;
  - a float coercion was written out twice, in `collect/query.py` and
    `agent/chat/citations_auto.py`, beside a third in `kernel/decoders`.

  Every such helper that needs only the standard library now lives in
  `kernel/`:

  | Was | Is |
  | --- | --- |
  | `mirobody.standardize.local_day` (`zone_for`, `resolve_tz`, `local_day`, `window_for`; no longer re-exported by `mirobody.standardize`) | `mirobody.kernel.local_day` |
  | `mirobody.utils.req_ctx`, `.tasks`, `.plugin_dirs`, `.i18n` (with `utils/locales/`), `.coerce`, `.llm_output` | `mirobody.kernel.req_ctx`, `.tasks`, `.plugin_dirs`, `.i18n` (with `kernel/locales/`), `.coerce`, `.llm_output` |
  | `mirobody.utils.file_types` and `mirobody.documents.detect` | `mirobody.kernel.file_types`, one module: a file's MIME type and its document kind |
  | `mirobody.utils.log.secret_fingerprint` (and the `mirobody.utils` re-exports of it, `get_req_ctx` and `update_req_ctx`) | `mirobody.kernel.ops.secret_fingerprint`; `mirobody.kernel.req_ctx` |

  Three things behave differently, all at the edges:
  - **`coerce.number`:** the two `_number` copies read a boolean as 1.0
    or 0.0. The one `coerce.number` reads it as `None`, as the decoders
    always did; both callers read numeric columns, where a boolean does
    not occur.
  - **`IMAGE_EXTENSIONS`:** `file_types.IMAGE_EXTENSIONS` had no reader
    and disagreed with the image suffixes the extractor uses (no `.tif`,
    no `.heic`); it is gone.
  - **`get_utc_now`:** it read the clock, which a kernel module does not,
    so it moved to its one caller, `collect/files/services/report_date.py`.

  What needs more than numpy did not join the library: it is
  `kernel/infra/` (the next entry).

  A stage calling another stage's own work is not shared code and did not
  move: ① parses and codes what it stores through `standardize`, and ③'s
  tools answer from `standardize.terminology`, `.pgx` and `.devices`.

  How to tell: in the import graph, every module outside `kernel/` that two
  stages use and that needs nothing beyond the standard library is a
  `standardize` module ① or ③ calls for ②'s answer. `lint-imports` checks
  every moved module under the numpy-only contracts.
- **The shared code that needs more than numpy is `kernel/infra/`; `utils/`
  is gone.** Shared code lived in two places, chosen by what it imported:
  `kernel/` held what numpy is enough for, `utils/` the database, the model
  clients and HTTP. A helper ① and ③ both use had to be looked for in both.
  `utils/` also imported `documents.render`, so the shared layer depended on
  ①. Now all shared code is under `kernel/`. `render` moved with the rest:
  ①'s extraction and the model clients both render pages, and PIL is why it
  is in `infra/`. There are no forwarding modules:

  | Was | Is |
  | --- | --- |
  | `mirobody.utils` and everything under it (`config`, `db`, `llm`, `http`, `sse`, `net`, `prompts`, `log`, `crypto`, `ephemeral`, `scheduler`, `distributed_lock`) | `mirobody.kernel.infra`, same names below it |
  | `mirobody.documents.render` | `mirobody.kernel.infra.render` |
  | `python3 -I mirobody/utils/config/hardware.py` | `python3 -I mirobody/kernel/infra/config/hardware.py` (`deploy.sh` and the local-models docs say so) |

  Nothing behaves differently. Two things a deployment may notice:
  - **Logger names:** they start with `mirobody.kernel.infra.`, so a logging
    configuration that named `mirobody.utils.…` needs the new name.
  - **The base install:** it is still numpy only. `kernel.infra` is exempt
    from the third-party contract and from nothing else; a new `protected`
    contract lets only the stages import it, so no other kernel module can
    bring SQLAlchemy or a model client into `pip install mirobody`. It stays
    under the no-stage contract, with one ignored edge:
    `infra.config.config` reads `mirobody.__version__`. The root package
    names stages only under TYPE_CHECKING, so importing it loads none.

  How to tell: `lint-imports` reports 7 contracts kept, and planting
  `from mirobody.kernel.infra import db` in any other kernel module breaks
  the new one.

### Upgrade notes

- **No table changes; run `mirobody recode` once.** Upgrade a Docker install
  with `git pull` and `./deploy.sh`, with the same `COMPOSE_PROFILES` it was
  started with; it pulls `thetahealth4mirobody/mirobody:1.6.6`. A folder made
  with `mirobody init` upgrades as the quick start says: `docker pull
  thetahealth4mirobody/mirobody`, the same `init` again, `docker compose up
  -d`. The schema replay at start changes no table. Then `docker compose
  exec mirobody mirobody recode` (`mirobody recode` in a source install)
  codes the stored readings with this release's vocabulary. Measured on a
  1.6.5 database holding six real reports and two 400-day Apple exports: the
  first run recoded every row under the new release and moved no daily figure
  or row count, and a second run changed nothing. A code changes only where
  this release's vocabulary reaches the name: `超声衰减` gained 81894-8 in one
  run; in another the model read that line as `脂肪衰减(dB/m)`, which stays
  uncoded, and no reading's code changed.
- **A file uploaded before this release may be missing readings: read it
  again.** The left eye of an eye report, every repeat measurement after the
  first and a urine 白细胞 printed after a blood 白细胞 were dropped as
  repeats (below). `POST /api/v1/data/reprocess-file` with the file's
  `file_key` (docs/file-processing.md) erases what the file stored and reads
  it again. `mirobody recode` codes stored readings with the new vocabulary;
  a reading with no side printed near it keeps the decision id it had.
- A request id is read from `X-Request-Id` only; `X-Trace-Id` is ignored.
- **langchain 1.4.9 is the oldest supported.** An existing environment needs
  `pip install -U deepagents langchain` (the Docker image already has both).
- Removed names, for code that imports Mirobody: `MedicationConcept.same_drug`
  (`mirobody.kernel.meds`), `rare_variant_gate`, `compare_reported_diplotype`,
  `RareVariantGate` and `PhenotypeChange` (`mirobody.standardize.pgx`),
  `is_convertible` (`mirobody.documents.detect`), `use_pseudonym_salt`
  (`mirobody.utils.log`), `clean_text` (`mirobody.utils.llm_output`),
  `is_routable` (`mirobody.agent.models.clients`), `CacheConfig`
  (`mirobody.collect.core`). Nothing in the repository called them.
- For code that links providers itself: `PlatformManager.link_provider` no
  longer takes `auth_type`, `LinkRequest` no longer has that field, and
  `LinkType` loses `TOKEN`, `EMAIL`, `LINK_TOKEN` and `API_KEY`, which no
  provider declared. The HTTP route still accepts `auth_type` in the body.

### Added

- **A test compares each private upstream method the agent overrides with
  the signature the installed upstream has.** The agent subclasses deepagents
  and langchain classes and overrides 14 methods whose names start with an
  underscore. deepagents 0.7.48 began passing `create=` to one of them, and
  nothing noticed until a long conversation needed a summary. The new
  `mirobody/tests/test_upstream_seams.py` finds the overrides by walking
  `mirobody/agent/` and fails, naming the method and the parameter, when
  upstream passes something an override does not accept. Two fakes in
  `benchmarks/genomics/test_review_regressions.py` had the same fixed
  signature and kept CI red after the middleware was fixed; they pass the
  rest through now. How to tell: `pytest -q
  mirobody/tests/test_upstream_seams.py` runs 16 cases, under deepagents
  0.7.23 and 0.7.48 alike.

### Changed

- **The READMEs start where most people start: Docker and one model API
  key.** The English README ran to 247 lines and
  2,700 words, a third of them on how to run it: a table to choose a route,
  then three install sections. Nearly all of the repository's traffic lands
  on the README, much of it from social links, and a reader there met a
  table of five routes before the first command. The route most issues
  describe, `./deploy.sh` with a single cloud key, was not among the
  choices; no README said what LOINC, UCUM or ICPC-3 are; and the only word
  on Theta was one closing line. The English, Chinese, Japanese and Russian
  READMEs now put the routes in one order (English: 235 lines and 2,488
  words, from 247 and 2,700). After the first screen comes "Quick start:
  Docker and one API key" (the key, the demo sign-in, a first upload,
  `mirobody doctor`), then "Run it 100% locally" (the command, what it
  needs, the three model sizes in one table, the first-run recording), then
  "Other ways to run it": one line each for no Docker, Codespaces, the
  engine alone and Theta. "Collect · Standardize ·
  Agent" keeps its diagram and table and now shows the three code systems on
  one example, one line each, with a link to the docs site's new "Medical
  codes in plain words" page. "Mirobody and Theta" names the three places a
  record can live: this repository, the Theta app, or an organization (Theta
  privately deployed, or a standardization API), and then "One engine, two
  standards": the open-source edition maps to public standards (LOINC,
  ICPC-3, UCUM) offline, by rules; Theta to a proprietary standard of 1,000+
  indicators curated by its medical team. The side-by-side table is on the
  docs site's home page. What left the README is where each link points: the
  no-Docker install is a new "Without Docker" section of docs/quickstart.md
  and its Chinese and Japanese editions, and the table of what leaves the
  machine is on the docs site's self-host page. A first cut also moved out
  the two things this edition is for, and they are sections again: running
  with no cloud model at all had become one line in "Other ways to run it",
  with a nav link that left the README for docs/quickstart.md, and who sees
  a family member's record had become one bullet. "Run it 100% locally"
  names MiniCPM5-2B, MiniCPM5-15B-A2.5B and Qwen4-35B-A3B with the download
  and the hardware each needs, and "Look after your family" shows the
  care-circle diagram over one paragraph: joining shares nothing, each
  member decides whether others may view or edit their record, and a
  parent's record can be kept for them until they claim it. Three of the
  nav's four links now land on a heading of the README itself; the fourth
  is the live demo. The image index (docs/images/README.md) says where each
  picture is shown. How to tell: in every README the first `## ` heading is
  the quick start and every in-page link lands on a heading; `wc -l
  README.md` prints 235.

- **The quick start also starts from the Docker Hub image, with no clone.**
  Every release publishes `thetahealth4mirobody/mirobody`, and since 1.6.4
  the image writes its own stack (`mirobody init`), but the README showed
  only the clone and `./deploy.sh`, so the route that needs Docker alone was
  found only in docs/quickstart.md, "With Docker only". The Docker Hub page
  offered a source tarball for "No Git?" instead. Each README edition now
  gives three lines after the clone (`mkdir`, `init`, `docker compose up
  -d`) and says that `./deploy.sh` is the route where Docker Hub cannot be
  reached, since only it falls back to a mirror; the Docker Hub page gives
  the same lines in place of the tarball and takes effect with the next
  release's page sync. How to tell: in an empty folder the three lines start
  the stack; on 1.6.5 (2026-12-14) every container was healthy 31 seconds
  after `docker compose up -d`, the demo seed logged 2,022 readings, and
  the setup link `init` printed opened the model choice.

- **The agent stack is installed at one set of versions everywhere.** The
  image, the compose install, `scripts/install_native.sh` and both CI suites
  now read `docker/constraints.txt`, which pins langchain, langgraph,
  deepagents and the provider SDKs exactly. Each used to resolve whatever was
  newest that day: on 2026-12-14 a fresh image got langchain-openai 1.8.9 and
  deepagents 0.7.49 while a two-week-old venv held 1.7.4 and 0.7.34, and
  these packages decide what reaches a provider's wire. A library install
  (`pip install mirobody[agent]`) keeps the ranges in `pyproject.toml`. How
  to tell: after `pip install -e '.[app,test]' -c docker/constraints.txt`,
  `pip show langchain-openai` says 1.8.9; `test_pinned_agent_stack.py` fails
  if an install path stops reading the file.

- **The benchmark jury asked every judge about every answer, where one
  verdict usually decides.** `jury.py` changes an automatic result only when
  every judge contradicts it: a split or a missing verdict keeps it, and an
  answer that fails on its tool, its language, a chart, a citation or the
  long context stays failed whatever the judges say. `judge.py` sent each of
  three judges all of a run regardless, 300 requests for 100 answers. It now
  sends no judge an answer that fails a check no jury overturns, and
  `--after JUDGES` names the judges that already read the run: an answer one
  of them judged the way the automatic checks did is not sent. Run the judges
  in turn, the cheapest first. Every answer's `final` in `jury.json` is the
  one a jury that read everything reaches; the test compares the two for
  every automatic result, every vote of three judges and every order of
  asking (41,472 juries), and again through both scripts. If each judge
  contradicts the automatic result on a share p of what it reads,
  independently, an answer costs 1 + p + p² requests in place of 3; p has not
  been measured, because no saved run at hand carries judge files. What is
  given up is part of the disputed list: an answer the first judge settled
  does not show whether a later one would have objected. `jury.py` prints
  how many were settled, and `judge.py --all` sends every answer as before,
  reusing verdicts already bought. An answer a judge left unread is not a
  missing verdict, but only while that still holds: `jury.py` checks it
  against the verdicts and the score as they are now, and an answer whose
  earlier judge was run again and no longer agrees is `incomplete` and names
  the judges to run again. A judge that is sent nothing writes its verdict
  file all the same. How to tell: `jury.py` prints "the judges were asked N
  time(s) ...; a jury that reads every answer asks M" and records it under
  `calls` in `jury.json`, with `settled` and `not_sent` under `counts`;
  `pytest -q mirobody/tests/test_local_jury.py`.
- **A request id is read from `X-Request-Id` only.** The server also took
  the id from `X-Trace-Id`, a header kept for callers of another backend, and
  a code comment named that backend. This repository serves no such callers,
  so the second header is no longer read: a request that sends only
  `X-Trace-Id` gets a fresh id, returned as `X-Request-Id` like any other.
  How to tell: `curl -si -H 'X-Trace-Id: abc' localhost:18060/api/health`
  answers with an `X-Request-Id` that is not `abc`.
- **Code that nothing called is gone.** Ten functions, methods and constants
  had no reference anywhere in the repository, tests and scripts included:
  `agent.filesystem.naming.strip_display_alias`,
  `agent.models.clients.is_routable`, `documents.detect.is_convertible`,
  `standardize.pgx.rare_variant_gate` and `compare_reported_diplotype` (with
  the two result classes only they built, `RareVariantGate` and
  `PhenotypeChange`), `utils.llm_output.clean_text`,
  `utils.log.use_pseudonym_salt`, `kernel.meds.MedicationConcept.same_drug`,
  and the constants `TARGET_DOSE_EVENT` and `CODE_INTERNAL_ERROR`. So had
  `collect.core.CacheConfig` and the three cache fields `AppleHealthPlatform`
  set and never read. All are deleted, along with five places where code sat
  commented out, the largest a pasted OAuth example in
  `user/auth/oauth_service.py`. The upload reply no longer carries
  `CODE_VERSION`, a marker no client read, and the default timezone is no
  longer looked up under a second key, `_DEFAULT_TIMEZONE`, that nothing set.
  The import contract for the library layer listed eight packages the project
  stopped declaring (asyncpg, boto3, pgvector, polars, redis, sentry_sdk,
  tqdm, zhconv); they are off the list. How to tell: `git grep -w` for any of
  these names finds nothing outside this file.
- **The agent does two things through deepagents and langchain that it used
  to do itself.** `langchain>=1.4.4` is `langchain>=1.4.9`, the first release
  with `ModelRefusalMiddleware`; deepagents' floor, 0.7.33, already has the
  public argument used below.
  - *Filesystem permissions.* The harness passed its mount permissions to
    `FilesystemMiddleware` through a private argument, `_permissions`, which
    deepagents deprecated in 0.7.31 and removes in 0.9.0; every summary of a
    long conversation logged the warning. It passes `permissions`.
  - *A refusal.* langchain's `ModelRefusalMiddleware` is in deepagents'
    default stack from some release on (0.7.48 has it, 0.7.31 did not), so a
    model's refusal ended a turn two ways depending on the installed version.
    `harness.standard_middleware` names it, and the entry under Fixed says
    what the person sees.
  `harness.provider_key` also asked deepagents for the provider key and then
  worked it out again as a fallback; it asks once, and
  `test_upstream_seams.py` fails if that function moves. Prompt caching is
  unchanged: `UniversalPromptCachingMiddleware` keeps the block-level
  breakpoints the entry under Fixed describes, which a relay to Bedrock needs
  and deepagents' own Anthropic middleware does not set. How to tell: no
  `_permissions` deprecation warning in a long conversation, and `pytest -q
  mirobody/tests/test_model_refusal.py` passes.
- **The list of gates is written once, and it is the list CI runs.**
  AGENTS.md said to run five commands before calling a change done. CI runs
  eleven, and the one that kept a branch red this month, `python -m unittest
  discover -s benchmarks/genomics`, was not among the five: pytest does not
  collect that directory. CONTRIBUTING.md and docs/testing.md each carried a
  list of their own, and no two of the three agreed. AGENTS.md now lists the
  five to run while working and the six CI adds; the other two pages point
  to it and keep only what is theirs (docs/testing.md, the wheel check that
  belongs to a release). CONTRIBUTING.md also said the README ships in three
  languages and the web client in four; they are four and five. How to tell:
  the `ruff` line in AGENTS.md is the one in
  `.github/workflows/test-build.yml`.
- **What makes two rows the same reading is written once.** In
  `collect/observations.py` four lookups each spelled out the same
  comparison (name, start, end, source, vendor record, panel), the chain
  count and the account merge spelled it out row against row, and the
  insert named the same columns again as its conflict target. Six copies of
  the most load-bearing rule of the write path, any five of which could be
  edited without the sixth. The columns now live in `_READING_KEY` and
  `_READING_KEY_NULLABLE`; `_same_reading()` builds every comparison from
  them and `_CONFLICT_TARGET` builds the insert's. The SQL sent to the
  database is the same text as before, whitespace aside. How to tell:
  `pytest -q mirobody/tests/test_observation_identity.py` checks that the
  conflict target is the column list of the unique index in
  `schema/30_observations.sql`, and that each statement uses the one
  comparison.
- **Oura and WHOOP format a pulled package through one method.** Each
  provider had its own `format_data`, the same thirty lines with the
  vendor's name swapped in, and the copies had drifted: WHOOP dropped a
  package that named no account, while Oura decoded it and handed on records
  with an empty user id, which the platform then counted as a failed post.
  Both now call `BasePullProvider.format_pulled(fmt_input, vendor)`. For a
  package with an account the records are the same as before: checked on
  every shipped sample of both vendors, 40 cases. What changes is Oura's
  package with no account, now dropped with an error log as WHOOP's and
  Garmin's are, and the processing note, which carries the same keys for
  both. The three vendor decoders also shared a two-line identity converter
  under a private name; it is `same` in `kernel/decoders/_common.py`. How to
  tell: `pytest -q mirobody/tests/test_pulled_package_format.py`.
- **A provider links by its own type, and nothing checks the type the
  request names.** docs/provider-guide.md says a link is stored "under the
  provider's own `auth_type`, whatever the request said", and that is what
  every provider's `link` does. `PlatformManager.link_provider` nevertheless
  took the type the client named, mapped it through nine names, four of
  which (token, email, link_token, api_key) no provider declares, and
  checked the credentials against it before the provider saw them. A
  request that named another type than the provider's was refused for
  credentials the provider never asked for. The check, the four names and
  the `auth_type` field of `LinkRequest` are gone, about fifty lines.
  `POST /api/v1/pulse/user/providers/link` still accepts `auth_type`, which the
  web client sends, and answers a refused link with the same message as
  before. What changes: a request whose named type disagrees with the
  provider's is now linked by the provider's. How to tell: `pytest -q
  mirobody/tests/test_provider_link_types.py`.
- **The upload socket's handler is four named steps, and it has tests.**
  `websocket_upload_health_report` was 203 lines nested nine deep, and it
  told whether the connection had been set up by catching `NameError` on a
  variable it might not have assigned. Nothing tested it but a real upload,
  although the HTTP middleware never runs for a WebSocket, so this handler
  checks the token and the second factor itself. It is now
  `_caller_of` (token and second factor), `_connection_id` (whose tab
  connection to attach to), `_handle` (one message) and `_closed_for_quiet`
  (the idle limit), with a 53-line loop around them. What the client sees
  is unchanged: the same close codes and reasons, the same messages, the same
  limits. Three log lines went: an info line per ping, a debug line every
  thirty quiet seconds, and an info line repeating the connection id. How to
  tell: `pytest -q mirobody/tests/test_upload_socket.py`, 15 cases, which
  pass on the old handler too.
- **The MCP endpoint's handler is one method per JSON-RPC method.**
  `McpService.mcp_handler` was 350 lines: transport checks, the personal
  link, notifications, version negotiation and five methods' work in one
  body, with every error spelled out in full about fifteen times. It is now
  an 18-line dispatcher over `_rpc` (reads the request, or answers one that
  never reaches a method), `_tools_list`, `_tools_call`, `_initialize`,
  `_discover` and `_ping`, a method table that names them, and
  `_tool_result`, which shapes a tool's answer. 96 lines fewer. What a client
  sees is unchanged: 47 requests covering every branch (wrong verb, bad
  body, bad method, an expired personal link, notifications, each method,
  each kind of tool answer, each authentication failure) get byte-identical
  responses before and after. How to tell: `pytest -q
  mirobody/tests/test_mcp_answers.py`.
- **The OAuth token endpoint is one method per grant, and it has tests.**
  `OAuthService.token_handler` was 302 lines: reading the client's
  credentials, both grants, and RFC 6749's error answer written out in full
  seventeen times. Nothing tested the endpoint that mints the tokens an MCP
  client reads a person's record with. It is now a 26-line handler over
  `_authorization_code_grant` and `_refresh_token_grant`, with `_redeem`
  (takes a code out of the store, once), `_mint`, `_tokens`, and
  `_oauth_error` for RFC 6749's error answer; 127 lines fewer. Every answer
  is unchanged: 79 requests (each refusal of each grant, each kind of token
  minted, Basic and form credentials, a replayed code, a store that cannot be
  read, in-process and shared code stores) get the same status and body
  before and after. How to tell: `pytest -q
  mirobody/tests/test_oauth_token_grants.py`, 77 cases, which pass on the old
  handler too.
- **The health-indicators answer is built from named parts.**
  `_envelope_for`, which turns the rows of `query_health_indicators` into the
  answer the model reads, was 155 lines with 79 branch points: the cut, the
  window, a trend's sentences, bands and units, provenance and the next step
  in one body. It is now a 60-line function over `_coverage_notes`,
  `_span_note`, `_trend_notes`, `_reading_notes`, `_record_notes` and
  `_next_steps`, each under 30 lines. The file is 42 lines longer, for the
  six signatures and docstrings. The answer is unchanged: the old and the
  new function, called on the same 30,000 generated inputs (every method and
  view, dated and not, banded and not, rows with and without each field the
  notes read), return equal envelopes every time, and those inputs reach
  every statement of the new functions. How to tell: the existing tests of
  the answer, `test_finding_verbatim.py` and `test_extraction_regressions.py`,
  pass unchanged.
- **The genotype normalizer reads as its two paths.** `normalize`, which
  decides whether a raw genotype call becomes a GT against its dbSNP site,
  was 114 lines with 82 branch points, the VCF and the microarray decoding
  interleaved and the same "unresolved" call written out fifteen times. It
  is now a 27-line function over `_basis` (the site's identity and
  coordinates), `_vcf_call`, `_array_call`, `_ploidy` and `_uncalled`.
  `NORMALIZER_VERSION` is unchanged because no call changes: the old and the
  new function, called on the same 200,000 generated calls (every chromosome
  kind, sex, strand, VCF GT and allele shape, with and without a site),
  return equal results every time, and every one of the 17 outcomes
  (`called` by each strand check, `no_call`, `not_applicable`, each reason
  for `unresolved`) is among them. How to tell: the genomics benchmark suite
  and `test_postgres_regressions.py`'s genotype cases pass unchanged.
- **The file listing's query, filter and row are three functions.**
  `FileDbService.get_files_paginated`, behind the data page's file list, was
  213 lines doing five things: the filter, two statements, the per-row
  conversion (local time, status, failure reason, notice) and the total. It
  is now 66 lines over `_listing_filter`, `_listed_file`, `_local_time` and
  `_upload_status`, 38 lines fewer. The listing is unchanged: the old and the
  new function, given the same 20,000 generated requests and rows (scene and
  source filters as text and as lists, every status, abandoned processing,
  naive and aware times, an invalid zone, three languages, a statement that
  fails), sent the same statements with the same parameters and returned the
  same answer every time, reaching every statement of the new functions.
  How to tell: `test_postgres_regressions.py` and `test_upload_no_readings.py`
  pass unchanged against PostgreSQL 17.
- **Storing a batch of uploads is a loop over storing one.**
  `upload_files_to_storage`, behind `POST /files/upload`, was 165 lines,
  most of them one file's steps inside the batch loop, and it kept a list of
  each refused file's reason that nothing read. It is now a loop over
  `_store_one`, 76 lines fewer, and the PHI log baseline loses the line the
  old count's name needed. The answer is unchanged: the
  old and the new function, given the same 20,000 generated batches (empty
  files, refused extensions, an invalid folder, a store that refuses, half
  answers or raises, a file that cannot be read), put the same objects in
  the store and returned the same answer every time, reaching every
  statement of the new functions. How to tell: `POST /files/upload` answers
  as before.

### Fixed

- **Six coding answers the review of this release found wrong.** Four come
  from this release's eye and rule-class work and never shipped:
  - `Axial length (left)` read `left` as a second analyte, and the unit then
    chose body height (8302-2), whose LOINC names include `Axial length`.
    A half that is only a side word is no analyte now, so the name codes the
    left eye's axial length (66067-0), as `Axial length OS` did.
  - An alias confirmed on the right eye coded an `OU` column (both eyes, no
    code) to the right eye; it now asks `side:unstated`, as a panel row does.
    `K1 OS` under `角膜曲率值` found no panel row, because the panel lists
    `K1`; the side the name states now reaches the panel as a heading's does.
    A title that names both eyes in Chinese was read past: in
    `双眼角膜曲率值` and `双眼生物测量` the `眼` was taken for a marker and
    `角` or `生` for the organ, so the title lent no side and the alias
    still coded the right eye; `眼` and `耳` after `双` are the organ now.
    And `Axial length` under `IOLMaster OU`, a name LOINC codes only per
    eye, kept the sideless answer its unit picked, body height (8302-2);
    it now asks `side:unstated`, while `OD` and `OS` still answer their eye.
  - `白色念珠菌 检出` (an organism found, against an allergen IgE code) put the
    printed value into the refusal's reason, which becomes the evidence of a
    decision row every reading of that name and unit shares and which
    erasing a record does not delete. The reason names the code only, and
    the coder calls it `value:conflict` rather than `unit:conflict`. It
    states no finding either way: it said "an organism reported found" for
    `未检出` and `not detected` too, and now says "a culture or detection
    result".
  - A stored `k[IU]/L` or `[IU]/mL` did not pass the IgE unit check the
    printed `kUA/L` passed, so recoding a stored row and reading the report
    again disagreed under one decision id. The check now compares the unit
    as `normalize_unit` writes it, the form the decision id is keyed by:
    a full-width `ｋＵＡ／Ｌ` answered cow milk IgG (107746-0) where `kUA/L`
    answered IgE (7258-7), both under one id. A unit the engine does not
    read (`KIU/L`, `iu/ml`) is keyed by its folded letters, and is now
    matched folded too: `ＫＩＵ／Ｌ` answered IgG where `KIU/L` answered IgE,
    under one id. `U/mL` stays out. `HPV 81` (no
    LOINC code alone) was asked about as `name:ambiguous`; it is refused as
    `engine:uncoded`.

  One is older: `CMV-Ab` refused to answer through `CMV` alone (#322), but
  the bracket shape did not, so `甲型流感病毒(抗体)` answered the influenza A
  RNA code and `CMV(Ab)` a DNA load. A bracketed `Ab`, `Ag`, `抗体` or `抗原`
  now holds the answer to that role, in any case and either script, trying
  the role joined back to its name (`甲型流感病毒抗体`, 22096-2) first. Every
  pair of capitals was first read as initials, so `CMV(AB)` still answered
  a DNA load (30246-3) and `HBs(AG)` the surface antibody (22322-2), and
  `HCV(抗體)` answered an RNA code; only `AG` after the anion gap
  (`阴离子间隙（AG）`) is initials now, in any case. The role word is folded
  as the name a decision is shared under is (`name_key`), width and the
  spaces of a Chinese word included: `CMV（ＡＢ）` answered the DNA load,
  `HBs（ＡＧ）` the surface antibody and `HCV(抗 體)` the RNA code, each under
  the decision its plain spelling asked about or answered otherwise, so
  which answer a record held depended on which file came first; and
  `阴离子间隙(Ag)` asked where `阴离子间隙（AG）` answered. The 40,559-name answer snapshot is
  unchanged. How to tell: `pytest -q mirobody/tests/test_laterality.py
  mirobody/tests/test_rule_error_classes.py`.
- **An eye's axial length printed with no side joined the height series.**
  LOINC lists `Axial length` among body height's related names, and the
  only codes whose COMPONENT it is are the right eye's (64742-0) and the
  left eye's (66067-0). With no OD or OS in the name or its heading,
  `Axial length 23.47 mm` answered body height (8302-2), in 1.6.5 as well.
  A name that is exactly the COMPONENT of a measurement LOINC codes only
  for the left and the right of one structure now asks `side:unstated`
  when its words reached another code, as `眼轴长度` asks. Of the 250
  such COMPONENTs, `Axial length` was the only one that answered another
  code; `Function`, the COMPONENT of sided codes on eight structures, is
  left alone, since a side would not say which. A name run into its own
  abbreviation is read by the half that answered it: `Axial length (AL)`,
  `Axial length AL` and `Axial length - AL` are no COMPONENT, so neither
  this check nor a heading's OD or OS reached them, and 23.47 mm was stored
  as body height, 0.02347 m, under any heading. And `Axial length (both)` is
  two analytes by name until millimetres choose body height, after the side
  was checked; the side is checked again on what the unit chose. Of 43,419
  names under each side, the 158 whose answer moved are such names, each
  now answering as its name without the abbreviation does. A side printed
  beside the abbreviation was not read either: `printed_side` trimmed the
  side's delimiters, a bracket among them, so `Axial length (AL) OD` and
  `OD Axial length (AL)` left `Axial length (AL`, and `Axial length AL OD`,
  answering nothing whole, had no code to read its half by; both were asked
  where the heading's OD was coded. The bracket the name closed is kept,
  and the half is read by what the name less its side answers. Of 20,518
  names that print a side, only those of this shape moved, from asked to
  the code the name without its abbreviation has on that side; no name of
  the answer snapshot moved. How to tell:
  `mirobody resolve "Axial length"` answers that the side decides, and
  `pytest -q mirobody/tests/test_laterality.py` passes.
- **Two readings of one page were stored as one.** `same_reading`, which
  folds two reads of one printed row into one stored row, compared the value
  less its unit, so a blood `白细胞 5 10^9/L` and a urine `白细胞 5 /HPF`
  under one table were one reading and the urine row was lost. Two units one
  value cannot share now keep two readings; a unit only one row prints, or
  `10^9/L` beside `10*9/L`, still folds. And a model's row was dropped
  whenever the table rules had read a row of the same name, so a right eye's
  table hid the left eye's prose under it; the name now stands for the
  rules' row only on the same side and in a unit one value can share. The
  text the model is sent had the same blind spot one step earlier: a prose
  line whose name and value a table row had read was cut as that row's
  copy, so the left eye's `23.4 mm` under a right-eye table of `23.4 mm`, or
  a urine `白细胞 5` beside a blood `白细胞 5`, never reached the model. Such
  a line is kept now unless its side, its own or its heading's, and its
  unit agree with the row's; a copy under the same side, and a line that
  prints no unit, are still cut. A line is held to the rows it names, when
  it names any: a urine red cell count of 5 /HPF shares the urine
  `白细胞 5 /HPF` line's value and unit, and made it a copy of the blood
  count. And `5/HPF` or `5 /HPF↑` printed no unit as the line was read, so
  the line was cut beside a blood count of 5; so did a unit closing a
  sentence or carrying a bracketed flag (`5 /HPF。`, `5 /HPF，建议复查`,
  `5 /HPF（高）`, `5 10^9/L。`, `10^9/L(H)`). Sentence marks now end a unit,
  and the number before a unit is read with it, so a punctuated line reads
  the unit the same line reads without it. The rows of a document, and their dates, are read
  once for this rather than once per pair, so 100 rows printed `Negative`
  take about 3 ms rather than 155, and 100 rows of one value on one date
  4 ms rather than 45. How to tell: `pytest -q
  mirobody/tests/test_extraction_regressions.py`.
- **Three paths through stored rows lost a side or a reading.** All three
  follow from this release's per-eye identity (#449):
  - The batch sweep that retracts a card value printed again on another
    screenshot of one upload grouped by name, value, unit and time. A file
    with both eyes measured alike, and a second file repeating the right
    eye, lost the left eye as the right eye's copy. The heading's side is
    now part of the group, read from `panel_text`, so rows written before
    the key carried it count too.
  - A migration numbered a file's second reading of one folded name at one
    time (`K1` and `k1`) `repeat:2` within one call, and
    `migrate-observations --verify-only` looked for it unnumbered and called
    it missing; written one row per batch, the second met the first's
    identity and was counted `differs`. A migration now numbers a file's
    readings by the name they were printed under: a name already stored
    keeps its number, and only a second name that folds onto it takes the
    next. Numbered by value instead, a rerun that read again the unit an
    early migration had left off stored a second reading `repeat:2` beside
    the unitless one, where it had amended it. Verification reads the
    numbers the same way, and both fetch them with one query per batch
    rather than one per row. A file upload still numbers within its own
    call.
  - A row written before the side was keyed kept its heading, but a recode
    left both eyes' uncoded readings in one local series while a new upload
    split them. The coder now reads the heading's side for the local series
    of any row.

  How to tell: the three tests beside
  `test_each_eye_is_coded_to_its_own_series_and_a_recode_keeps_it` in
  `mirobody/tests/test_postgres_regressions.py`, with
  `MIROBODY_TEST_POSTGRES_DSN` set.
- **An upload that failed said it had completed, and a reconnect lost one in
  flight.** The client sends `upload_end` after its last chunk whatever
  happened to it, and the handler answered "completed" unconditionally: a
  chunk refused as not base64 was followed by a completed upload with
  nothing received and nothing processed. A refused chunk now marks the
  upload failed, and `upload_end` answers `error` "File upload incomplete"
  unless every declared file arrived; it no longer overwrites the status the
  processing reports. A tab that reconnects under its connection id replaces
  the old socket, and the old socket's exit then removed the new socket and
  its upload in flight; a socket now leaves only if it is still the one
  registered. An upload is now processed exactly when its `upload_end`
  will say completed. A good chunk after a refused one sent the file to
  processing while the end said the upload failed, and a bad chunk after
  the last good one failed an upload already being processed; a failed
  upload now refuses further chunks ("Upload failed, start it again"), and
  a chunk after processing began changes nothing. Arrival was counted, not
  matched: `b.txt` under a start that declared `a.txt` was processed in its
  place, and of two files declared `a.txt` one was stored. A chunk for an
  undeclared file is refused, and `upload_start` refuses two entries with
  one name or an entry with none. A replaced socket is closed, and what it
  still sends, or its quiet timeout, no longer reaches the tab's new
  upload. Moving the check for a started upload ahead of the progress and
  received notices let a tab that reconnected while the old socket's
  handler waited on one, and sent its last chunk again, start processing
  twice, once from each handler; the check is made again with no wait
  between it and the start. How to tell: `pytest -q mirobody/tests/test_upload_socket.py
  mirobody/tests/test_upload_input_edges.py`.
- **Garmin could not be linked by sending back what the provider list said.**
  `GET /user/providers` gives Garmin's `auth_type` as `oauth1`; `POST
  /user/providers/link` required the field and its enum had no `oauth1`, so
  the request was a 422 with the field or without it. The field is optional
  and any value is accepted; the provider's own type decides the link, as
  `docs/provider-guide.md` says. How to tell: `pytest -q
  mirobody/tests/test_provider_link_types.py`.
- **A refusal was shown and then forgotten.** When the model declined,
  langchain's refusal middleware raised out of the graph: the turn showed the
  model's words, but no reply was stored, so the next turn's model read two
  questions in a row and none of what it had said. The harness's own
  `RefusalAnswerMiddleware` takes its place (deepagents replaces it by name)
  and turns the refusal into the turn's answer inside the graph, in the
  asker's language when the model gave no words. How to tell: `pytest -q
  mirobody/tests/test_model_refusal.py`.
- **An MCP tool that answered with a date broke the HTTP response.** The
  text of a tool's answer was encoded with dates as ISO strings, but
  `structuredContent` kept the Python `datetime`, and the JSON-RPC response's
  own encoder raised on it. `structuredContent` is now read back from the
  text, so the two always agree. A `tools/list` probes the database once per
  question rather than once per tool (the two genotype tools shared one), and
  the `mcp result` log's `size_bytes` is the response body's byte length,
  where it counted characters of a second encoding. How to tell: `pytest -q
  mirobody/tests/test_mcp_answers.py`.
- **Device readings and lab names cost more CPU than they needed.**
  `heading_side` read a device reading's name for a side although a device
  reading has no heading, and the resolver decoded seven fields of every
  candidate to compare one. On the review's micro-benchmark, 5,000 heart-rate
  readings through `prepare` and `coding_for` take 100 ms rather than 169,
  and 1,000 lab-name lookups 312 ms rather than 413; every answer is the
  same, and the 40,559-name answer snapshot is unchanged. The check for a
  name coded only per side (below) gives 10 ms of that back on English
  names and none on Chinese ones; 1,000 English names run into their
  abbreviation (`Hemoglobin (HGB)`) take 490 ms rather than 467.
- **`scripts/e2e_docker.sh` failed three checks on a healthy stack.** Its
  step 2b asked for mom's seeded total cholesterol with no language and
  expected mmol/L. Since #390 the unit follows the reader, so that request
  answers in mg/dL, and the step reported a broken unit on 1.6.5 and on this
  release with nothing wrong. The step now asks twice: with no language it
  expects mg/dL alone, and with `Accept-Language: zh-CN` it expects mmol/L
  alone, the converted mg/dL panel keeping what it printed. What the model
  reads over MCP must be in mg/dL alone, whatever its language.
  `demo/README.md` said the same series reads in mmol/L for everyone; it now
  names the reader. How to tell: `scripts/e2e_docker.sh` against a demo stack reports
  no failure in step 2b.
- **Three upload inputs were taken without complaint and handled wrongly.**
  A negative `limit` or `offset` on `GET /api/v1/data/uploaded-files` went
  into the SQL and answered 500 "Failed to get uploaded files."; it is now
  refused as a malformed parameter (422), as the indicator and export lists
  already did. An upload-socket chunk that was not base64 (`%%%`) decoded to
  nothing, because `b64decode` drops characters outside its alphabet, and the
  file was reported "received successfully" at 0 bytes; it now gets
  `upload_error` "Failed to decode file data". The web client sends plain
  base64, so its uploads are unaffected, and an empty file's empty chunk is
  still accepted. A name the model writes for an upload can hold a unit, and
  `TSH检验结果_2.1mIU/L.txt` reached the agent's `/library`, which keeps one
  path segment, as `L.txt`; a `/` or `\` in a generated name is now `-`.
  Names already stored keep the name they have. How to tell: `pytest -q
  mirobody/tests/test_upload_input_edges.py`.
- **Six shapes of report line got a confident wrong code.** Each was a
  class, not a row, so each is closed by a rule:
  - *One HPV genotype per row.* A genotyping report prints `HPV26`,
    `HPV 6`, `HPV 52`; the index answered a pool of types (114952-5, the
    sixteen-type pool, for `HPV26`; 21441-1, 6+11+42+43+44, for `HPV 6`) or
    nothing. A name that reads as exactly one genotype now answers that
    type's DNA code: the curated row where there is one (16 and 18, #358),
    else the any-specimen NAA code (61374-5, 61393-5, 61382-8). A type LOINC
    has no code for alone (`HPV 81`) is refused with that reason rather than
    given a pool. `高危型HPV` and `12 HR-HPV` still answer their pools.
  - *An antibody filed as the organism.* 130 derived Chinese aliases drop
    `抗体` from their target, so `风疹病毒抗体` answered a rubella culture
    (6548-2) and `梅毒螺旋体抗体` a Treponema [Presence] test. A name that
    says antibody (`抗体`, `Ab`) now accepts only an antibody component and
    tries `<target> Ab`; with none (`乙酰胆碱抗体`), no code.
  - *A named immunoglobulin class.* `巨细胞病毒抗体-IgM` answered a CMV
    culture (5835-4) and `EB病毒-IgG` an EBV DNA load (36923-1). A name with
    one class answers that class's antibody (24119-0, 20490-9) or no code,
    never a combined `IgG & IgM` or `IgG+IgM` code, so an IgM never joins
    the IgG series. OCR's `lgM` for `IgM` is read as the class. A total
    immunoglobulin (`Иммуноглобулин Е (IgE)`), one in a specimen
    (`脑脊液IgG`) and a code whose own name states the class another way
    (`IgA 抗体`, an antibody against IgA; `精子 IgG 结合位置`) are
    unchanged. A drug-dependent antibody now answers only a name that says
    what induced it: `中性粒细胞抗体` answered a warfarin-induced test.
  - *A bare allergen.* `豚草` answered a whole-blood histamine release test
    (7652-1) and `白色念珠菌` a lymphocyte proliferation assay: cell-response
    codes rode the everyday-specimen bonus and now lose it. An IgE unit
    (`kU/L`, `IU/mL`, `kUA/L`) now picks the IgE code over the IgG one
    (`牛奶 2.1 kUA/L` answered cow milk IgG, 107746-0; now 7258-7), and an
    organism reported found (`白色念珠菌 检出`) gets no code. `kUA/L`,
    ImmunoCAP's spelling, now normalizes to `k[IU]/L`, LOINC's example unit
    for allergen IgE; it was unknown, so the unit gate never ran on it.
  - *A result word with its own mark.* `Negative(-)`, `阴性(-)`, `弱阳性`,
    `±`, `未见` and `检出` read as prose and placed no constraint on the
    code's scale, while the bare `阴性` did: `尿红细胞(镜检) 未见` kept a
    count code (30391-7) and now answers [Presence] (33051-4). The same
    rule now refuses such a word under a quantity unit (a dipstick's
    `Negative(-)` printed beside `mmol/L`), as it always refused `阴性`.
  - *`管型` alone* answered renal tubular casts (30079-8), the commonest
    of the 109 cast codes its key posts; it is every cast a sediment shows,
    so it now answers casts per low-power field (9842-6), and
    `尿管型（高倍视野）` the high-power count (9439-1). `肾小管管型` still
    answers 30079-8.

  To check: `mirobody resolve HPV26 风疹病毒抗体 巨细胞病毒抗体-IgM 豚草 管型`
  answers 61374-5, 17550-5, 24119-0, 102556-8 and 9842-6, and
  `pytest -q mirobody/tests/test_rule_error_classes.py` passes;
  `standardize_build/answer_snapshot.tsv` moves 411 of 40,557 names, almost
  all an antibody or allergen name leaving a culture, a DNA test or a cell
  response, or a class-named antibody that had no answer. Known
  limits: a bare `IgE`, `IgG` or `免疫球蛋白M` still answers nothing, and
  a qualitative `梅毒螺旋体抗体 阴性` is still refused by the unit gate,
  because the default antibody code is drawn as blood and its qualitative
  siblings as serum.

- **A document's second reading of one name, at one time, was dropped as a
  repeat (#449).** Every row of a file had one identity per name and time,
  so the database kept the first and counted the rest as replays: an eye
  report's left eye, printed under the right eye's name with the side above
  its column, the second and third keratometry rounds, and a check-up's
  urine 白细胞 after its blood 白细胞. The upload still reported them
  stored. The writer now numbers a file's repeats of one name and time
  that differ in value, unit or side (`source_record_id` `repeat:2`,
  `repeat:3`), so each is stored; a copy (a summary page repeating a detail
  row) and a replay of the same extraction are still skipped row for row.
  How to tell: an eye report's `Comp. AL` shows two readings, one per eye.
- **The vocabulary had no code for either eye, and no CD4 count (#449).**
  The 2026-09-20 cut dropped nine LOINC families whole (eye, obstetrics,
  audiology, cell markers, imaging, neonatal, genetics, GI, specimen) as
  families that never hold a reading. Each holds readings beside its forms
  and orders, and the resolver benchmark has no case from any of them, so
  the loss did not show. The cut now keeps their codes that take a value
  about the person and drops their orders, dates, spectacle prescriptions,
  specimen paperwork and exam doses; it drops tests on a donated blood
  product unit, volumes transfused and device attributes from every family;
  and it keeps a code's left, right and unsided siblings together or fails
  the build. Inside those families it also drops what is no reading of the
  person: a fetal size or age computed from other measurements, an
  incubator's or a refraction instrument's settings, a sample's quality
  flags, water and feed, and a cell population's response to a laboratory
  stimulus. Their related names carry everyday words, and kept, they took
  `头围` (a fetal weight formula), `TNF-α` (a CD4 stimulation ratio) and
  `BPD` (the femur/BPD ratio). 65,841 codes (was 63,416): 2,695 added, 270
  removed. `standardize_build/answer_snapshot.tsv` now records what 40,532
  vocabulary names answer, and `test_answer_snapshot.py` fails when a cut
  or an alias row moves one. How to tell: `mirobody resolve "CD4+ T cells"`
  answers 24467-3, not a SARS-CoV-2 stimulation assay (101644-3), `IOP OS`
  answers 79893-4, and `头围` still answers 9843-4.
- **A side of the body printed with a reading did not reach its code
  (#449).** LOINC puts the side in the code (64742-0 is the right eye's
  axial length, 66067-0 the left's). The resolver now reads a side from the
  name (`右眼眼压`, `IOP OD`, `眼压(左)`) or, when the name has none, from
  its section heading (`轴长值 OS | 左`), and answers that side's code. Both
  sides fused to one organ in an exam's title (`双肾` in
  `体检肝胆胰脾双肾彩超检查`) is the exam's scope: it reaches the kidneys'
  readings only, so the liver and spleen under it keep their one series. A
  name with one code per side and no side printed anywhere (`眼轴长度`) is
  `needs-input`, reason `side:unstated`, instead of the right eye's code
  LOINC's Chinese variant happens to list it under. Uncoded readings of the
  two sides keep two local series. The OCR and extraction prompts now keep
  a column's side heading with every block under it, and two sides with one
  value are no longer folded into one reading. `视力`, `骨密度` and
  `T-score` abstain rather than answer a near-vision, heel or hip code. A
  trailing `左右` is "about" (`病程10天左右`), not a side. How to tell: an
  eye report's two axial lengths chart as two series.
- **An eye biometer's own labels stayed uncoded (#449).** The reporter's
  page prints `Comp. AL`, `K1`, `K2` and `ΔD` per eye; after the fixes above
  both eyes were stored, yet none was coded, and `Comp. AL` alone answered
  an antiglobulin test's complement reagent (1003-3). `Comp. AL` now
  answers the eye's axial length on the side the name or heading states
  (64742-0 right, 66067-0 left) and asks which with none. Under an eye
  biometry heading (`轴长值`, `角膜曲率`, `IOLMaster`, `Keratometry`), `K1`
  and `K2` are the cornea's flat and steep power (28994-2/28996-7,
  28995-9/28997-5) and `ΔD`/`ΔK` its cylinder (95309-1/95311-7); with no
  single eye in the heading they need input rather than take the right
  eye's code. Elsewhere `K1` is still not guessed. A bare `AL` stays
  uncoded: an IOLMaster 500 prints one per scan, failed scans included.
  How to tell: reprocess an eye biometry report and each eye's `K1` charts
  under its own LOINC code.
- **Some report names answered another test, or nothing.** `菌落计数`
  answered thrombopoietin, `全血细胞计数（伴手工分类）` an M. tuberculosis
  interferon release assay, `转铁蛋白受体` nothing, and `制造商名称`
  LOINC's device manufacturer field. The two blood counts now answer the
  panels LOINC's reviewed Chinese names give them (57022-6, 57782-5), the
  transferrin receptor the soluble one (30248-9); a colony count, multidrug
  resistance, a resistive or pulsatility index and turbidity, none of which
  names its specimen or vessel, abstain as `ambiguous`; a device's name and
  maker as `not_reading`. How to tell: `mirobody resolve 菌落计数` abstains.
- **A blood-group antigen read `Jk^a antibody`.** LOINC's newer consumer
  names write the antigen with a caret; the label now reads `Jk(a)`, as
  LOINC's older names and blood banks write it.
- **A chat session's title has one writer, and once set it stays.** Two
  places wrote `th_sessions.summary`. An upload through chat that a client
  flagged `isFirstMessage` wrote "file: " and the file names cut to ten
  characters (`file: bloo...`), and never replaced a title. After a first
  question the agent wrote a model's title, and did replace one. On the web
  client's sessions the upload's write did nothing, since `/api/session`
  had already made the row; the web client never sends the flag anyway. On a
  session an upload reached first, it inserted a row with no
  `query_user_id`, which the by-person history does not list, and its
  `file: bloo...` title kept the model's title from ever being written:
  reproduced on PostgreSQL 17 with the checked-in schema. The upload's
  writer is gone and `isFirstMessage` is no longer read; a session with
  files gets its title from the first question, like any other. The agent's
  writer fills only an untitled session (`''`, `NULL`, `New Session`), in
  one statement, so two turns titling at once leave the first title, and a
  title a person gives a session will not be overwritten. How to tell:
  `test_only_the_chat_module_writes_th_sessions` finds the two writers, and
  `MIROBODY_TEST_POSTGRES_DSN=… pytest mirobody/tests/test_postgres_regressions.py -k title`
  runs the database cases, which fail on the old writer.

- **The 100-question benchmark passed answers that also asserted something
  wrong.** Its checks asked only whether the expected value appeared. Built
  from the gold of all 100 cases, an answer that gave a wrong value and then
  "corrected" it to the right one passed 83 of 83 times, and all six absence
  answers passed after adding an invented reading ("8 月平均睡眠 7.2 小时，没有
  异常" counted as reporting absence). "A no-call means your genotype is
  normal", "positive (1+), not negative" and a latest reading given as another
  day's also passed. Three checks now read what an answer asserts:
  `fabricated` (a reading for the day, measure or site the record has none of,
  or a value no tool showed), `contrary` (the opposite of an expected
  conclusion, unnegated) and `committed` (the newest reading or an extreme
  given as another value, or a correction between the gold and another value);
  a requested chart must also draw only values the tools showed. A unanimous
  jury may overturn them as it does `facts`, and the judge's rubric names the
  same three faults. Verdicts bought under an earlier rubric were never asked
  about those faults and overturn `facts` only (`judge.CLAIMS_RUBRIC`;
  `jury.py` prints how many answers they called correct stay failed): before
  that, three such verdicts turned an invented sleep duration into a jury
  pass. On the 882 graded answers of the 2026-10 30-question runs
  they failed three answers, each one the manual grade had marked wrong (ten
  misreadings of correct answers there were fixed first, so that is in-sample).
  On 260 answers written on 2026-12-14 without sight of these rules (160
  correct, 100 wrong) the claim checks failed 6 of the first 80 correct answers
  and, with those fixed, 4 of the next 80; all ten are fixed and are rows of
  the contract test, so expect a few correct answers in a hundred to fail a
  claim check on wording nobody has listed, and to need the jury. Of the 100
  wrong answers the earlier checks passed 20 and these pass 7; the README
  names the kinds that still pass.
  `score.py` now rescores against the manifest a run saved and lists every
  answer that changed in both directions. The suite is `harness100-20261210`,
  with the questions and facts of `-20261208`; its totals are not comparable.
  To check: `pytest -q tests/agent/test_local_eval_contract.py -k "assert or
  record_does_not_hold or two_values or every_gold or rescoring"` and
  `pytest -q mirobody/tests/test_local_jury.py`, then `score.py <results>` on
  a saved run and read its `pass -> fail` lines.

- **A Claude model under a gateway's name stopped answering at 4,096 output
  tokens.** langchain-anthropic finds a model's limits by its exact name and
  gives a name it does not know `max_tokens` 4096 and no profile. A gateway
  renames models, so an `llm_type: anthropic` entry for `claude-sonnet-5-5-th`
  was sent 4096 where `claude-sonnet-5-5` is sent 128000: a long answer ended
  mid-sentence with `stop_reason: max_tokens`, thinking counted against the
  same 4,096, and with no input window declared the summarisation and the
  tool-result paging ran on their no-profile defaults. Such an entry now
  takes the limits of the model it names, found by dropping the name's
  trailing segments (`claude-fable-5.2-th`, then `claude-fable-5-2`, then
  `claude-fable-5`), which also covers a model newer than the installed
  package. The gateway is still asked for its own name, and an entry's
  `max_tokens:` and `profile:` stand. How to tell: the log line
  `limits taken from claude-sonnet-5-5` when the model is built, and
  `test_claude_gateway_names.py`.
- **`deepagents>=0.7.19` admitted a langchain-anthropic that raised on a
  gateway's usage.** deepagents is what brings langchain-anthropic, and
  before 0.7.33 it accepted releases older than 1.7.8, which add up the two
  cache-write lifetimes and raise `TypeError: unsupported operand type(s)
  for +=: 'int' and 'NoneType'` when a usage names only one. A relay to
  Bedrock answers that way: 5 of 9 whole (not streamed) answers that wrote
  to the cache failed on langchain-anthropic 1.7.4, none on 1.7.10
  (2026-12-14). A chat turn streams and was not affected; `agent.ainvoke`
  and any other whole answer were. The floor is now `deepagents>=0.7.33`,
  the first release that requires langchain-anthropic 1.7.10. The Docker
  image and a source install with `docker/constraints.txt` already held
  1.9.1 and do not change; this is for `pip install 'mirobody[agent]'`
  beside older packages. `test_pinned_agent_stack.py` now also fails when a
  pinned version is outside the range `pyproject.toml` declares. How to
  tell: `pip show langchain-anthropic` says 1.7.10 or later.
- **Prompt caching now covers the whole conversation wherever the provider
  can cache it; on several paths most of it was billed in full on every
  call.**
  Through `ChatAnthropic`, the conversation was marked for caching only by
  the request's top-level `cache_control`, which Anthropic's own API honours
  and Bedrock, with any gateway relaying to it, drops without an error; the
  last message now carries a block-level breakpoint, which every platform
  honours. Through an OpenAI-compatible client (OpenRouter and
  the like) the breakpoint went on the last message, and langchain-openai
  removes `cache_control` from tool and assistant blocks, so no call in a
  tool loop carried one; it now goes on the latest question, where it
  survives. GPT on the Responses API now sends a `prompt_cache_key` derived
  from the system prompt, which routes repeats to where the prefix is cached.
  Human and tool messages are sent as blocks on every call, so a message does
  not change form once it stops being last and break the prefix. Over a
  three-turn session relayed to Bedrock, input read from cache went from
  41-55% to 77-81% on Claude Sonnet 5.5 and Opus 5.5 and from 10-28% to 76%
  on GPT (two runs, on langchain-openai 1.7.4 and on 1.8.9). A Claude model
  that still cannot be cached, one behind an OpenAI-compatible endpoint
  other than OpenRouter's, read nothing from cache and said nothing; it now
  logs a warning naming the model, once a process, with the way out: the
  gateway's Anthropic-format endpoint (`llm_type: anthropic`) or OpenRouter.
  How to tell: from the second call of a turn, `cache_read_input_tokens` (or
  `cached_tokens`) covers the earlier tool results, not only the system
  prompt and tools.

- **OpenAI's retired o-series names still chose OpenAI's request shape.**
  `o1`, `o3` and `o4` no longer select OpenAI's thinking parameters or the
  Responses cache key: OpenAI's API shut down `o1`, `o3-mini` and `o4-mini`
  on 2026-10-23 and `o3` and `o3-pro` on 2026-12-11, and its models are
  `gpt-` now. An entry that still reaches one of those names elsewhere keeps
  its reasoning effort by setting `thinking_style: openai`.
- **A reading whose name is also a complaint's got no LOINC code from
  `standardize_reading`.** `Temperature 36.8 Cel`, `尿糖 5.6 mmol/L`,
  `尿糖 阴性` and `FIT 阴性` came back uncoded, refused as fever, glycosuria
  and a seizure, while `resolve_reading` alone answered 8310-5, 15076-3,
  2349-9 and 29771-3. The guard refused every name ICPC-3 codes as a
  symptom, with a value or without. It exists because the index matches a
  complaint's words to some code (`发烧` once reached a Crimean-Congo virus
  assay, `Fever` still reaches Fever in Mother), and a value alone does not
  tell the two apart: `Fever 阳性` and `Shock 5 U/mL` each fit the code
  they reached. Such a name now keeps its code only when a curated alias row
  names the test, not when it merely shares a string of the index, and the
  value or unit agreed with the code. `Resolution.curated` says which route
  was taken, and `resolver_overrides.tsv` names `temperature` and `FIT`.
  `发烧`, `头痛` and `咳嗽` are refused with or without a value, as are
  `Fever 阳性` and a symptom's name with no value. Every `resolve()` answer
  over the 24,096 names in the alias tables is the same code as before. The
  MCP `standardize_reading` tool calls the same function; file uploads never
  went through this guard (a file row is a measurement or a finding, and only
  a journal's symptom row is coded on ICPC-3). How to tell:
  `mirobody.standardize_reading("Temperature", "36.8", "Cel")` has the
  coding 8310-5.

- **The first-run recording still showed Qwen3.8-27B as the large local
  size.** `docs/images/setup-demo.gif` and its Chinese, Japanese and Russian
  editions, under "Run everything 100% locally" in the four READMEs, were
  recorded on 1.5.4 to 1.5.10: two local sizes, Qwen3.8-27B as the large
  one, and `deploy.sh` starting image 1.5.4. 1.6.5 made the large size
  Qwen4-35B-A3B, added the medium size and has the setup page suggest the
  size that suits the machine. All four are recorded again on 1.6.5: what
  `deploy.sh` prints, with its `This machine:` line, then the page on a
  48 GB Mac suggesting the large size, finding llama.cpp on the host and
  loading Qwen4-35B-A3B and GLM-OCR. How to tell: the recording's size
  cards read Small, Medium and Large, the last marked "Suits this computer".
- **What a report prints beside its readings got LOINC codes of its own.**
  Header fields, column titles, identifiers, a scanner's settings, a
  record's headings and the room's air were coded by their words alone:
  `姓名 张三` as a pathologist's name, `单位` as transfused red-cell units,
  `Method ECLIA` as a left-atrial volume, `Specimen ID` as a toxic mushroom,
  `室温` as room temperature. `standardize_reading` and `resolve_indicator`
  gave them a code, and an upload stored them as readings. Two changes, both
  in the resolver, so every entry path agrees. A new deliberate non-answer,
  `!not_reading` in `resolver_overrides.tsv`, lists such names; the upload's
  own list from #235 (scanner settings, history headings) moved there, and
  the upload now drops a row whose name the resolver lists, instead of
  keeping a second list. And a name that reaches a code about someone or
  something else (a person's name, address or telephone, the room, the
  community's air, the clinician, which device took a reading) is refused
  by that code's LOINC axes, the code kept as `rejectedCode`; the upload
  keeps such a row, uncoded, since a misread analyte can land there too.
  Not listed, on purpose: `Altitude`, which the device catalogue codes
  41905-1, and `心电图检查`, the ECG section's heading, whose 8612-4 is right
  when a conclusion is printed beside it. How to tell: `standardize_reading("单位")`
  and `standardize_reading("Name", "Jane Doe")` carry no `coding`, and
  their `reasonKind` is the new `not_reading`.

- **The roadmap still called the large local size 27B.** Its "Out of scope"
  said photo understanding stays with "the large 27B size"; since 1.6.5 the
  large size is Qwen4-35B-A3B, which reads photos. How to tell: `grep -n
  '27B size' docs/local-models-roadmap.md` prints nothing.
- **A model that declines to answer is shown declining, not as a failure of
  the service.** deepagents 0.7.48 puts langchain's `ModelRefusalMiddleware`
  in its default stack, and it raises `ModelRefusalError` when a reply is a
  refusal block. The turn had one handler for every unexpected exception, so
  the person read "The service hit an internal error (ModelRefusalError).
  Please try again", for a reply that was no error of the service and that
  a retry does not change. On a deepagents without the middleware the same
  reply ended the turn with no answer. The harness now adds the middleware
  on every version, and the turn shows the model's own words as its answer,
  or, when it gave none, one sentence in the asker's language. How to tell:
  `pytest -q
  mirobody/tests/test_model_refusal.py` builds the agent with a model that
  answers with a refusal block and reads the words back as text.
  `test_upstream_seams.py` also checks the four private upstream names the
  agent imports, and that the model is offered neither `task` nor a native
  tool the harness excludes.
- **Three failures in the settings routes reach the web client as
  messages.** `server/envelope.py` says a router's failure is the envelope
  with an HTTP-like `code` while the status itself stays 200, which is what
  the web client was written against: its HTTP layer rejects any other
  status before the handler that reads `code` and `msg` runs. `GET
  /api/user/settings` for an account that is gone answered with status 404,
  and `POST /api/user/virtual` answered its two failures with status 500, so
  that handler never received "User not found." or "Failed to create the
  virtual user." All three now answer through `err` and `failed` like every
  other route. The two mail validators (Mandrill
  and SMTP) also each carried the same 28-line `verify`; it is one method
  on the mixin they already shared. How to tell: `pytest -q
  mirobody/tests/test_router_envelope_status.py` fails when a router other
  than the two named in `server/envelope.py` builds a response with a
  status of its own.
- **A file deleted while it is being read does not get its text written
  afterwards.** A handler writes a file's extracted text to its row as soon
  as it is read, so the agent can open a chat attachment before extraction
  finishes. That statement was the one writer of `th_files` without `is_del
  = false`: a delete during extraction, which is one click, left the text on
  the deleted row. It has the guard now. Two smaller repetitions went with
  it: the genotype handler wrote out the base class's progress helper three
  times, and the upload's "now on the person's clock" looked the zone up
  itself beside `observations.user_tz`. How to tell: with
  `MIROBODY_TEST_POSTGRES_DSN` set, `pytest -q
  mirobody/tests/test_postgres_regressions.py -k deleted_while` passes, and
  fails when the guard is taken out.
- **An AMD GPU on Linux no longer suggests a size the page then runs on the
  CPU.** `local.machine` counted the GPU, so the setup page could badge
  Large as "Suits this computer" and say it runs entirely on the GPU, while
  "Start the model service" opened the CPU container: on Linux the Compose
  service uses NVIDIA GPUs only, and docs/local-models.md has no other route
  there. The sizes are now fitted to the CPU on such a machine, and Linux with
  an NVIDIA GPU beside a larger AMD one runs on CUDA rather than opening the
  CPU tab. `describe` still names the AMD GPU and deploy.sh still says a
  Vulkan llama-server started by hand would use it. Windows and WSL are
  unchanged: llama.cpp's Vulkan build uses any vendor's GPU there.

## 1.6.5

### Upgrade notes

- **One new column, added on start; nothing to run afterwards.** Upgrade a
  Docker install with `git pull` and `./deploy.sh`, with the same
  `COMPOSE_PROFILES` it was started with; it pulls
  `thetahealth4mirobody/mirobody:1.6.5`, and with `local` or `local-cpu`
  llama.cpp's `server-cuda-v1.1.1` or `server-v1.1.1`. The schema replay at
  start adds `person_changed_at` to `th_medication_plan` and marks the plans
  already stopped or removed; no other table changes. A deployment that
  provisions its own schema (`BOOTSTRAP_SCHEMA: false`) runs the column's
  `ALTER TABLE` and the `UPDATE` beneath it in
  `mirobody/schema/31_medications.sql` first.
- **If you chose the large local size, choose it again.** It is a different
  model now, Qwen4-35B-A3B, a 29.6 GB download on first use; the preset no
  longer serves `qwen3.8-27b`, so until a size is chosen on the setup page
  it shows the answering model as missing and the chat fails. The old
  model's 13 GB or so stay in the `mirobody_models` volume until removed:
  `docker compose exec llama rm -r
  /models/models--ISTA-DASLab--Qwen3.8-27B-GSQ-RCO-GGUF` (`llama_cpu` with
  `local-cpu`).
- **A cloud key that used its default model now uses the newer one.**
  OpenAI chats with `gpt-6.2-sol`, DashScope with `qwen4-max`, and Anthropic
  reads documents with `claude-haiku-5-5` (Changed, below). To keep the old
  one, set the entry's `model_env` variable in `.env`, for example
  `OPENAI_CHAT_MODEL=gpt-6-sol`, and run `docker compose up -d`.
- **A medication corrected or confirmed before upgrading can still be undone
  once by a re-import.** A re-import of an Apple clinical record now leaves
  a plan the person changed as they left it, but a correction or a
  confirmation made before 1.6.5 left no mark (Fixed, below); a stop or a
  removal did, and is kept.

### Added

- **The large local size is Qwen4-35B-A3B, which reads photos itself.** On
  llama.cpp v1.1.1 and a 48 GB Apple-silicon Mac, Qwen3.8-27B ran out of time
  (600 s) on 13 of the 30 quick questions of `benchmarks/local_models`
  (`run.py --smoke`), at a median 545 s an answer. Large is now the Qwen
  team's Qwen4-35B-A3B (Apache-2.0), a mixture of experts that works about 3B
  parameters per token, as unsloth's UD-IQ3_XXS (29.6 GB with its vision
  projector). On the same 30 questions (`harness100-20261023c`, 2026-12-09)
  ggml-org's Q4_K_M (33.5 GB) and this build each answered 29 correctly after
  review and none wrongly, and stored the same 420 of 429 printed rows; this
  one held 22.4 GB at peak beside GLM-OCR against 26.8. Its 11.5 GB n-gram
  table is read from disk as rows are needed, so little of it stays in memory.
  The GPU preset turns on the model's own multi-token-prediction head as a
  draft (`spec-type = draft-mtp`, `spec-draft-n-max = 2`): on the Mac greedy
  output was the same byte for byte, and the 30 questions took 12% less answer
  time for the same output, at 23.3 GB peak; it writes copied numbers 40-50%
  faster and prose 15-18%. The median answer was 69 s with the draft, 51 s
  without and 58 s for Q4_K_M: with thinking on, a 30-question median moves
  that much from run to run, and the total time is the steadier measure. Both
  presets serve it (`docker/local-models.ini`, and
  `docker/local-models-cpu.ini` without the draft, which was not measured on
  CPU cores); it needs llama.cpp v1.1.1 or later, and an older server logs
  `unknown pre-tokenizer type: 'qwen4'`. The guides (docs/local-models.md,
  docs/model-choice.md, each in English, Chinese and Japanese), the roadmap
  and the four READMEs name it. On an RTX 4090 (24 GB, 2026-12-10) it sits
  whole on the GPU beside GLM-OCR, loaded before or after it, at 22.0 GB;
  there the draft wrote 30% faster and took a third off thinking replies, for
  prompts read 6% slower, and changed the wording of some greedy replies but
  not their figures (`benchmarks/local_models/GPU.md`). To check: with
  `LOCAL_MODEL=qwen4-35b-a3b`, `mirobody doctor --probe` passes chat, text,
  vision and OCR, and the model server's log says `creating MTP draft
  context`.

- **The setup page can say which size suits the machine.** It offered three
  sizes with fixed hints ("a Mac with 32 GB, or an NVIDIA GPU with 24 GB") and
  left the person to know their GPU's memory, and the app could not tell: in
  its container it sees Docker's VM, not the Mac or the GPU. `deploy.sh` now
  asks the host with `mirobody/utils/config/hardware.py` (the host's
  `python3`, standard library only): an Apple-silicon Mac's memory
  (`sysctl`), NVIDIA GPUs (`nvidia-smi`), AMD GPUs (the amdgpu driver's sysfs
  on Linux, the driver's registry value on Windows and under WSL) and the
  system memory. It writes the answer to `.env` as `LOCAL_HARDWARE`, prints
  `This machine: …`, and adds a line when the model profile does not suit
  the machine (`local-cpu` beside an NVIDIA GPU or on a Mac, `local` with no
  NVIDIA GPU, an AMD GPU the Compose service cannot use). `GET /api/setup`,
  with the setup token, returns `local.machine`: the machine, the backend
  llama.cpp would use, how each size runs there (`gpu`, `partial` with some
  of a mixture of experts' experts in system memory, `cpu`, `no`, or
  `unknown` where a figure is missing) and the size to suggest: the largest
  that runs all on the GPU or the Mac, else the largest mixture of experts
  that runs partly on the CPU, else the smallest that runs at all. The
  figures are new `LOCAL_SETUP` tier fields, `gpu_gb`, `ram_gb`,
  `experts_gb` and `cpu_gb`; `experts_gb` is read from the GGUF files, and
  `gpu_gb` and `ram_gb` are estimates until measured on an NVIDIA GPU. The
  AMD readers follow the drivers' documented formats and have not run on an
  AMD machine. The setup page (mirobody-web, built into `frontend/`) opens
  a new deployment on that size, badges it "Suits this computer", says what
  the machine has and how each size runs there, in its five languages; its
  large-size hint now says a 48 GB Mac (it said 32). To check: `python3 -I
  mirobody/utils/config/hardware.py` prints the machine, and after
  `./deploy.sh` `.env` holds `LOCAL_HARDWARE`.

- **`benchmarks/local_models/gpu_check.py` and `gpu_stack_check.sh` measure
  the sizes on an NVIDIA GPU** (`benchmarks/local_models/GPU.md`): each size
  beside GLM-OCR in llama.cpp's own CUDA image, both load orders, GPU and
  system memory per model, where the experts went, speed, a photo, and the
  same on the CPU image; then the whole stack built from the checkout, with
  `mirobody doctor --probe` for each size. First run, an RTX 4090 (24 GB) on
  2026-12-09: every size loads beside GLM-OCR and passes `doctor --probe`; the
  large size sits entirely on the GPU when it loads before GLM-OCR, and keeps
  1.6 GB of its experts in system memory when it loads after. The setup page's
  GPU and CPU figures (`gpu_gb`, `cpu_gb`) now come from that run instead of
  estimates. No machine's suggested size changed; without a GPU the large size
  is now judged instead of unknown, and a 24 GB machine no longer lists the
  medium size, which peaked at 18.2 GB. A second run on 2026-12-10, of the
  large size as it ships (MTP draft, thinking budget), measured it at 22.1 GB
  on the GPU with GLM-OCR, as `gpu_gb` had estimated, and 23.0 GB with no GPU,
  now its `cpu_gb` in place of Q4_K_M's 29.0, so a 32 GB machine without a GPU
  lists it as running on the CPU. `gpu_check.py` now times the requests in
  both load orders, asks at high effort to reach the thinking budget, and
  counts the layers whose experts `--fit` left in system memory, which
  `offloaded 42/42 layers to GPU` does not say. A third run timed the large
  size loaded first with and without its draft; `gpu_stack_check.sh` now
  switches sizes as the setup page does and lists any load that `--fit` could
  not place whole on the GPU. A fourth run loaded the large size whole in
  either order and after every change of size.

- **A medium local size, MiniCPM5-15B-A2.5B, between the 2B and
  Qwen3.8-27B.** The setup page offered two local sizes: MiniCPM5-2B, which
  runs on 16 GB with no GPU, and Qwen3.8-27B, which needs about 20 GB. On the
  100 questions of `benchmarks/local_models` the 2B answered 88 correctly
  after review and stored none of 18 handwritten values. The page now offers
  `medium`: OpenBMB's MiniCPM5-15B-A2.5B (Apache-2.0, Q4_K_M, 9.1 GB, text
  only, beside GLM-OCR like the 2B). In one run of the same questions
  (`harness100-20261023c`, a 48 GB Apple-silicon machine, llama.cpp b12974,
  2026-12-04) it answered 95 correctly after review and stored 16 of the 18
  handwritten values, at a median 53 s an answer against the 2B's 31.5 s and
  12.3 GB at peak against 8.2. Its GGUF carries the 2B's chat template byte
  for byte, so both presets serve it with `docker/minicpm5-2b.jinja`;
  `template_check.py` renders its five cases as Hugging Face does once the
  BOS is left to the tokenizer (`--bos ""`: llama.cpp adds it as a token).
  The page's small-size figures now come from that run too (8.2 GB and 32 s,
  were 7.6 GB and 18 s from October's 24 questions), so the two sizes
  compare; the large size keeps its October figures. On CPU cores it held
  15.7 GB at peak beside GLM-OCR, so Docker needs about 18 GB for it. The
  web client names the size and its hardware in its five languages
  (mirobody-web, built into `frontend/`). It needs llama.cpp v1.1.1 or later:
  an older server logs `unknown model architecture: 'minicpm5_moe'`. The
  guides (docs/local-models.md, docs/model-choice.md, each in English,
  Chinese and Japanese) and the four READMEs name it. To check: with
  `LOCAL_MODEL=minicpm5-15b-a2.5b`, `mirobody doctor --probe` passes chat,
  text and OCR, and the setup page lists Small, Medium and Large.

- **A model server on the host can require a key, `LOCAL_API_KEY` (#409).** The
  Mac and native Windows guides run `llama-server` on the host, where it
  answers any program on the machine and any web page open in its browser
  (it allows every CORS origin by default), and such a page can load or
  unload its models. Starting it with `--api-key` shut Mirobody out too: the
  local entries named no key, so chat and extraction sent `Bearer -`, and
  the questions about what the server runs (`utils/config/served.py`, the
  setup page, `mirobody doctor --probe`) sent no header at all. Every one was
  answered 401, and the setup page said "No model server answered … Start it
  and try again." A `MODELS` entry now takes `server_key`, the name of the
  variable holding the key its own server was started with. It is sent as
  the bearer when set; unlike `api_key`, an unset one leaves the entry on,
  and it redirects nothing through `<PREFIX>_BASE_URL` (`api_key:
  LOCAL_API_KEY` would have moved `local-ocr` onto `LOCAL_BASE_URL`, and
  `deploy.sh` would have called it a vendor key). The three shipped local
  entries send `LOCAL_API_KEY`, and so does every request to their server:
  chat, the utility surfaces, the router's status, context and vision
  questions, the setup page's listing and preload, and `doctor --probe`'s
  model listing. A server that answers 401 makes the setup page ask for
  `LOCAL_API_KEY` instead of a restart. Once a model is set up, the page
  sends the key to an address its caller names only for a signed-in
  session, the rule a save already follows, so a setup token copied out of
  a log cannot collect it. `deploy.sh` adopts it from the shell
  as it does `LOCAL_BASE_URL`, and `mirobody doctor` lists it among the keys
  present. Measured against llama.cpp b11429's router started with
  `--api-key`: before, a completion, a chat turn and the setup page's check
  were refused with 401 even with `LOCAL_API_KEY` set; now they answer, the
  router's status and context are read, and `doctor --probe`'s `served`
  check passes. The commands are in docs/local-models.md, "Require a key on
  a host model server", and its Chinese and Japanese editions. To check:
  start `llama-server … --api-key <key>`, put `LOCAL_API_KEY=<key>` in
  `.env`, run `docker compose up -d`, then `docker compose exec mirobody
  mirobody doctor --probe`.

### Changed

- **Three cloud defaults move to their vendors' newer models.** The model
  ids in `config.llm.yaml` were checked on 2026-10-06, and since then
  OpenAI shipped GPT-6.2 Sol, Alibaba Qwen4-Max and Anthropic Claude
  Haiku 5.5. An `OPENAI_API_KEY` now chats with `gpt-6.2-sol` (was
  `gpt-6-sol`, same price); a `DASHSCOPE_API_KEY` chats with `qwen4-max`
  (was `qwen3.8-flash`; DashScope serves no Qwen4 Flash, so `qwen-utils`
  keeps `qwen3.8-flash`); an `ANTHROPIC_API_KEY` reads documents with
  `claude-haiku-5-5` (was `claude-haiku-4-5-20251001`, at a tenth of its
  price). `gpt-6.2-sol` and `qwen4-max` passed `mirobody doctor --probe`
  (a tool round, a schema-bound answer, an image); Haiku 5.5 was not
  reachable from the test machine, and the request it receives was checked
  against Anthropic's documentation instead. Unchanged, because they are
  still their vendor's newest of their tier: Claude Sonnet 5.5, GPT-6 Luna
  and DeepSeek's `deepseek-flash`, which now serves V4.1 Flash's 1017
  build. Gemini stays on 3.8 Flash for now: Gemini 4 Hydrogen is untested
  on the native transport the chat entry uses, and on the compatibility
  endpoint its schema-bound answers took 77-170 s to 3.8 Flash's 3-4 s.
  `mirobody doctor` prints the model each surface selects; to keep an old
  model, set the entry's `model_env` variable in `.env` (for example
  `OPENAI_CHAT_MODEL=gpt-6-sol`).

- **The GPU preset no longer fixes the number of layers on the GPU.**
  `docker/local-models.ini` set `ngl = 99`. llama.cpp's `--fit`, on by
  default, moves a mixture of experts' expert weights to system memory when
  a model does not fit the GPU, but only when `ngl` is left unset
  (`common/fit.cpp`, v1.1.1: "n_gpu_layers already set by user"); with it
  set, a model that does not fit fails to load. The preset now leaves `ngl`
  to llama.cpp's default, which puts every layer on the GPU whenever the
  model fits, as before. The medium section sets `fit-target = 4096`, so that
  when it has to give up GPU memory it leaves room for GLM-OCR to load beside
  it; the large section leaves llama.cpp's 1 GiB (the 24 GB GPU entry under
  Fixed says why).

- **The Compose model images run llama.cpp v1.1.1 instead of b11429.**
  b11429 cannot load the medium size: MiniCPM5-15B-A2.5B needs b12847 or
  later. `llama` and `llama_cpu` now pull `server-cuda-v1.1.1` and
  `server-v1.1.1`, the release Homebrew installs and three commits after
  b12974, the build the small and medium sizes were measured on; those three
  change only the Hexagon backend and version numbers. On one request shape
  on the same machine (`speed.py`), the small size read a prompt at 761
  tokens/s against 555 on b11429 and wrote at 43 against 34, and it answered
  88 of the 100 questions after review against 88-89 on b11429 in October.
  The large size passes `doctor --probe` (chat, text, vision, OCR) on b12974
  as on b11429. `LLAMA_IMAGE` and `LLAMA_CPU_IMAGE` still name another build.
  To check: `docker compose config | grep llama.cpp:server`.

### Fixed

- **Right after a text-only local size loaded, a photo was sent to it, and the
  first `mirobody doctor --probe` read vision FAIL.** llama.cpp's router says
  whether a model sees only once it has loaded it, so until then the entry's
  `supports_image: true` stood and MiniCPM5-2B or -15B answered HTTP 500
  "image input is not supported" (RTX 4090, 2026-12-10); an upload's photo
  description fell back to its stored sentence. The vision route now asks
  again once the model has loaded, and the doctor reports that photos go to
  the OCR entry. To check: `pytest -q mirobody/tests/test_model_not_ready.py`,
  and the first `mirobody doctor --probe` with the small size after a restart
  passes.

- **A long conversation failed at the point it needed a summary, in any
  install that resolved deepagents 0.7.48.** That release passes `create=` to
  the history offload the genotype-safe summarization overrides, and the
  override's fixed signature raised `TypeError` on that turn.
  `deepagents>=0.7.19` admits 0.7.48, so a fresh 1.6.4 install has it too; an
  install that kept an older deepagents does not. The override now passes the
  rest of the arguments through. To check, with deepagents 0.7.48 installed:
  `pytest -q tests/agent/test_long_context.py`.

- **On a Chinese-language Windows, a prompt template with Chinese text became
  its own path.** Files named in `PROMPTS` were read in the locale's code page
  (cp936), the read failed on the first Chinese sentence, and the fallback
  used the path as the prompt, so the model's instructions read
  `C:\...\zh.jinja`. They are read as UTF-8 now, as the packaged templates
  are. In the same pass, `mirobody init` into a folder it may not write raised
  `AttributeError` on Windows (its message printed a uid, which Windows does
  not have) and now says to choose a writable folder, and the hardware probe
  behind the setup page's suggested size no longer raises on output it cannot
  decode (powershell.exe answers WSL in the Windows code page).
  `mirobody/tests/test_text_encoding_named.py` now fails on any text read or
  write in the package that does not name its encoding. Found by the Windows
  11 verification of 2026-12-09 (#423). To check: `pytest -q
  mirobody/tests/test_text_encoding_named.py mirobody/tests/test_stack_init.py`.

- **On a Windows clone the UCUM table failed its own check.** Git for Windows
  checks text out with CRLF endings by default (`core.autocrlf=true`), which
  changed the SHA-256 of `mirobody/res/ucum/ucum-essence.xml` that
  `units/essence.py` pins, so three unit gates failed and the MCP resource
  `mirobody://bundle` raised. The unit tools themselves were unaffected, as
  was any installed wheel. `.gitattributes` now checks the XML and TSV files
  under `mirobody/res/` out with LF, and `docker/*.jinja` as well:
  llama-server reads that chat template as it is, so a CRLF copy could put a
  `\r` in the prompt. A clone made before this keeps its CRLF copies until
  they are deleted and checked out again (`git checkout -- mirobody/res
  docker` restores what was deleted). To check: `git ls-files --eol
  mirobody/res/ucum/ucum-essence.xml` shows `w/lf`.

- **The Windows speed benchmark picked the CUDA build that cannot run on an RTX
  50-series card.** `speed_windows.ps1` piped `nvidia-smi` into `Select-Object
  -First 1`, and Windows PowerShell 5.1 stops a command piped that way and
  sets `$LASTEXITCODE` to -1, so the compute capability was never read: with
  both builds installed the CUDA 12.4 one without `sm_120` kernels was chosen,
  and every VRAM column read `n/a`. `nvidia-smi` now runs to completion before
  its first line is taken (`Get-NvidiaSmiLine` in `native-common.ps1`). To
  check: `benchmarks\windows\test-native.ps1`, which runs it against a
  stand-in `nvidia-smi`.

- **The shipped tests failed on a default Windows install, and CI's minimal
  install stopped at collection.** Tests read and wrote UTF-8 files in the
  locale's code page (75 errors under cp936), created symlinks a default
  Windows account may not make (WinError 1314), made a socket directory in
  `/tmp`, and built a relative path from the checkout to the temporary folder,
  which Windows cannot do when they are on different drives (eight cases with
  the checkout on D:). They name UTF-8 now, in `tests/` and `benchmarks/` as
  well, a symlink test skips with the reason where the system refuses one,
  `/tmp` is used only on POSIX, and the relative path is built only for the
  case that tests it, which skips across drives. Two test modules added in
  this release imported `openai` and `langchain_core`, which `pip install -e
  '.[test]'` does not install; `conftest.py` now lists them with their extras,
  and the jury test skips without `requests`, which CI's minimal job had only
  because twine brings it. To check: `pip install -e '.[test]' && pytest -q`
  collects and passes.

- **On Windows, a plugin directory spelled with `/` lost its package.** The
  directories in `MCP_TOOL_DIRS`, `AGENT_DIRS` and `TASK_DIRS` become package
  names by their separators, and on Windows only `\` was read as one, so the
  documented spelling `mytools/sub` named no package there: its files loaded
  one by one, and a module with a relative import failed. `/` counts as well
  now. A second Windows pass found it, with three more below
  (`benchmarks/windows/results/verification-2026-12-11.md`). To check: CI's
  Windows job runs `pytest -q mirobody/tests/test_plugin_dir_regressions.py`.

- **On Windows, the library resolved no named time zone.** Windows has no
  time-zone database, so with `pip install mirobody` alone `zoneinfo` found
  none, UTC included: a function given a zone raised `ZoneInfoNotFoundError`,
  and the `.[test]` install stopped at collection. The `[app]` extras brought
  `tzdata` in by accident. It is now a dependency on Windows only; it is data
  that `zoneinfo` reads, and the library still imports numpy alone. To check:
  CI's Windows job installs the package's own dependencies and runs
  `test_sleep_scores.py`.

- **`mirobody init` named a random file when it could not write the
  folder.** The message quoted the temporary file it had tried
  (`.compose.yaml.ojptvn2c`) instead of the folder given, on every system; it
  names the folder now. The test that needs a Unix socket skips on Windows,
  whose `socketserver` has no Unix-socket server. To check: `pytest -q
  mirobody/tests/test_stack_init.py`.

- **On a 24 GB GPU the large size often loaded partly on the CPU.** llama.cpp's
  `--fit` sizes a model to the GPU memory free when it loads. The setup page
  preloaded the answering model and GLM-OCR in the order of a Python set,
  which changes with every process, and choosing another size loaded the new
  one beside GLM-OCR or, with `--models-max 2`, beside the size before. On an
  RTX 4090 the large size loaded after GLM-OCR kept 8 layers' experts in
  system memory, read prompts at 555 tokens a second against 4,033 and wrote
  at 116 against 176 (`benchmarks/local_models/GPU.md`, 2026-12-10). The page
  now unloads what the model server holds, loads the answering model, and
  loads GLM-OCR once the router reports it loaded, in the background, since a
  first load downloads the model. The large size's preset also leaves
  llama.cpp's default 1 GiB of GPU memory free instead of 4 GiB, which counted
  GLM-OCR a second time when it was already loaded. Loaded after GLM-OCR, as
  on a model server started again and asked to read a document first, the
  large size now sits whole on the GPU too: 22.0 GB and prompts read at 3,948
  tokens a second on the same RTX 4090. To check: `pytest -q
  mirobody/tests/test_setup_preload_order.py`; on a GPU, `gpu_stack_check.sh`
  lists no `tensor overrides to CPU`.

- **Uploading a file with 401 in its name signed the person out**
  (thetahealth/mirobody-web#44). The web client read every upload message
  for "401", "Unauthorized" or "token … invalid", and the progress lines
  carry the file's name ("Uploading IMG_5401.jpeg: 50.0%"), so a photo named
  `IMG_5401.jpeg` or a report named `20240115.pdf` sent the person back to
  the sign-in page halfway through the upload. The server never reports a
  failed sign-in in an upload message: it refuses an expired or invalid
  token at the socket's handshake, which a browser cannot tell from a
  dropped network. The client no longer reads a sign-in failure out of any
  message (thetahealth/mirobody-web#45). When the socket will not open it
  makes one signed-in request, and a 401 or 403 there goes through the same
  handling as every other page, which signs the person in again or opens
  the sign-in page; before, once the socket had to reopen (after a server
  restart, or a page restored from the back-forward cache), an expired
  token failed each upload with "connection error" and nothing else. The
  chat stream likewise decides it was stopped from the stop button's
  signal, not from the word "aborted" in an error, which had ended an
  answer with no error shown. To check: on the Data page upload a file
  named `IMG_5401.md`, and the page stays signed in. Then set
  `ACCESS_TOKEN` in the browser's local storage to any other string, run
  `dispatchEvent(new Event("pagehide"))` in the console (it closes the
  page's upload socket, as leaving the page does), and upload again: the
  page opens the sign-in page.

- **The setup page said "The model is ready" while the chat page had no
  model to choose** (#413). The setup page read the `MODELS` table alone,
  but the chat page lists only the entries the agent offers from
  `load_llm_clients` that are also set up. The two disagreed when no agent
  loaded, and when a replacement agent left out the entry that was set up:
  IronM 0.8.0 offers only `deepseek`, so a deployment holding a DashScope key
  saw "Answers now come from qwen3.8-flash" and an empty model list. A save
  that leaves the chat page empty still keeps the key or server, which the
  utility entries use, but answers with the reason instead of "ready":
  which agent is running, what it offers, and what is set up. `GET
  /api/setup` names the model the chat page preselects as `chat_model`,
  including one moved to the top by `DEFAULT_MODEL` (it named the first
  ready entry in config order), and gives the same reason as
  `chat_unavailable`. Both need the setup token. The startup log, and the
  log after a save, add `the chat page has no model to offer:
  agent_class=… offered_count=…` beside `agent loaded`. To check: run an
  agent whose `load_llm_clients` returns only `deepseek`, save a DashScope
  key on the setup page, and the page answers with the reason, not "ready".

- **Four journal questions in the 100-question benchmark read two ways, and
  only one way was graded.** "When did I most recently report no energy?"
  expected 2026-08-18, an entry written "tired all the time", because the
  gold counts every entry filed under the complaint's ICPC-3 code; an answer
  of 2026-02-17, the last entry that says "no energy", failed. The same split
  ran through "dry eyes" (5 with "gritty eyes", 4 without), 2025's "neck
  pain" (1 "sore neck", 0 by the words) and 2024's "打喷嚏" (2 with
  "鼻塞", a different symptom, 1 without). On 2026-12-04 two models answered
  with both readings side by side ("4 by the name, 5 counting gritty eyes"),
  so no points were lost that day, but an answer giving only the words'
  reading fails. The questions and their automatic facts
  are unchanged; each of the four now carries both readings (`review` in
  `cases.jsonl`, built by `cases.py` from the journal entries) with what each
  must also say, for a new jury: `judge.py` writes one verdict file per
  model and reads the readings, and `jury.py` combines three or more judges
  from different model families, none from the answering model's, with the
  automatic checks. A unanimous jury overturns the `facts` check in either
  direction and nothing else; a split keeps the automatic result and is
  listed with each objection. `judge.py` no
  longer sends `temperature: 0`, which Claude Sonnet 5.5 and GPT-6.x reject,
  and allows reasoning judges 8,000 reply tokens instead of 500. The suite is
  `harness100-20261208`; its automatic totals are comparable with
  `-20261023c`. To check: `pytest -q mirobody/tests/test_local_jury.py
  mirobody/tests/test_local_judge_prompt.py`, and `jury.py --help`.

- **A part of a document the model server dropped was lost, and the upload
  still said it was done.** On a local model llama.cpp's router closed one
  page's extraction after 377 s ("Failed to read connection", HTTP 500): its
  15 readings were never saved, nothing asked again, and the file showed as
  completed. A page's request is now made a second time after a dropped
  connection or a server error, but not after a timeout, which has already
  waited its full time, and not for a model the router failed to load. A part
  still unanswered leaves the file failed, with the readings of the other
  parts saved and the reason "the model did not answer for N of the file's M
  parts", so the file list offers Reprocess. To check: `pytest -q
  mirobody/tests/test_extraction_part_lost.py`.

- **A tool call the model wrote as text was shown and saved as the answer.**
  MiniCPM5-15B, asked for a sleep average, ran `code_exec` four times, had
  the same code refused four more, went over its cap, and in the turn's last
  call, made with tool calls off, wrote `<function name="code_exec">…` into
  the answer; after 522 s that markup was the reply. In a reply with no parsed
  call, a call written to one of the turn's tools is now cut
  (`WrittenCallMiddleware`); when nothing else is left, the model is asked
  once more, with no tools, for the answer in words. The stream never shows a
  reply that opens with such markup as the answer. To check: `pytest -q
  mirobody/tests/test_written_call.py`.

- **Importing an Apple clinical record again undid what the person had done
  to its medications.** The import writes each plan with the store's `put`,
  which rewrote every column of a plan already stored: a plan the person had
  stopped read active again, a corrected dose, schedule or end went back to
  the record's, a confirmation was withdrawn, and a removed plan came back on
  the list. A plan from a `MedicationRequest` also started on the day of the
  import, so every re-import moved its start to that day, and the order's own
  dates were dropped. Now a stop, a resume, a removal, a correction or a
  confirmation, from the web client, the API or the journal, stamps the plan
  `person_changed_at`, and a re-import rewrites only a plan without it: one
  nobody has changed still follows a record the clinic revised. An order's
  plan starts and ends on its dosage bounds, then its dispense validity, then
  the day it was written; only an order with none of them starts on the
  import day. The schema replay at start adds the column and marks the plans
  stopped or removed before it existed; a correction or a confirmation made
  before then cannot be told from an import, and the next re-import still
  undoes it. A deployment that provisions its own schema (`BOOTSTRAP_SCHEMA:
  false`) runs the column's `ALTER TABLE` and the `UPDATE` beneath the course
  table in `mirobody/schema/31_medications.sql` before upgrading. To check:
  `pytest -q mirobody/tests/test_apple_medication_request.py`, and with a
  database `pytest -q mirobody/tests/test_postgres_regressions.py -k
  "reimport_keeps or marker_existed"`.

- **A model citing a medication made up its row id.** `query_medications`
  showed no ids, so DeepSeek cited a Metformin plan as `[r1]` (2026-12-04) and
  the local models did the same. A plan, a recorded dose and a course now each
  carry one, minted like a reading's, and `/api/citations` resolves it live
  with `kind: medication`: a plan or dose since deleted is "gone". Before,
  such an id fell through to the aggregate branch and resolved "ok" over no
  readings. To check: `pytest -q mirobody/tests/test_medication_rids.py`.

- **Titles, summaries and page extraction halved a local answer's speed.**
  `local-utils` is the agent's own model with thinking off, and llama.cpp
  serves it with two slots sharing one batch, so a side request sent while a
  person waited took half the model: the large size read prompts at about 75
  tokens/s alone and half that beside one, and did not finish its benchmark
  questions in time. A side request to the same local model (same address and
  model id) now waits while an answer is being written, for up to 600 s, then
  goes anyway; a request the answer makes itself (an image `read_file` sends
  to the model) never waits, and a cloud route is never held. The profile's
  scenario, written by the worker process, is not held. To check: `pytest -q
  mirobody/tests/test_answer_gate.py`.

- **The large local size thought at its template's highest everyday level.**
  The app tells a local model's template only whether to think, and Qwen4's
  template then thinks at `high`: on 30 questions (IQ3, 2026-12-09) it wrote
  197k characters of reasoning and the run took 63 minutes. The `local` entry
  now asks for `low` (`chat_template_kwargs.reasoning_effort`), sent only
  while thinking is on: Qwen4's template answers a level sent with thinking
  off with HTTP 500, and every `local-utils` request has thinking off, so
  the level cannot be set on the model server. At low the same questions took
  38 minutes with a third of the reasoning, and 28 passed to 27. MiniCPM5's
  templates do not read the key. One question, a sleep average, still
  thought past 600 s at either level, so the large size's presets now also
  stop thinking after 2,048 tokens (`reasoning-budget = 2048`; a request with
  thinking off is unaffected). With low effort, the budget and side requests
  held while an answer is written, the 30 questions took 24 minutes against
  52 with the MTP draft alone, at a median 31 s against 69, and 29 passed;
  the sleep question, cut off mid-thought at the budget, answered right in
  242 s. To check: `pytest -q tests/agent/test_chat_thinking_policy.py
  mirobody/tests/test_local_model_contract.py`.

- **The medication history called every ended plan "open", and gave no dose.**
  A plan entered with an end date keeps an open course, because that date can
  still move, and the history view read the course as stored: a 25 ug plan
  entered for 2024-07-25 to 2024-09-07 read `closed_by=open` with no end, as did
  all 18 ended plans in a benchmark database (2026-12-09). Asked for the first
  dose and when it ended, a model swept the view's end date one day at a time
  over 49 calls and answered that it had no dose. An open course whose plan has
  passed its end date now reads as `completed` on that date in the history view,
  in `GET /api/v1/medications/{plan_id}` and `/courses`, and in a cited course
  (`meds.settle_courses`); nothing is written back. Each history row also
  carries its plan's dose, since a dose change is a new plan. To check:
  `pytest -q mirobody/tests/test_medication_history.py`.

- **Medications imported from Apple Health were missing from the medication
  history.** The Apple import writes each plan with the store's `put`, which
  stores no course, and `query_medications(view="history")`,
  `GET /api/v1/medications/{plan_id}` and `/courses` listed stored courses
  only, so every plan imported from a clinical record was left out of all
  three. A plan with no course stored now reads as the course its dates imply
  (`meds.courses`): open from its start, `completed` on an end that has
  passed, or `stopped`, with its dose in the history view; a cited course
  resolves the same way. Nothing is written, so plans already imported read
  right without a migration or a re-import, and a re-import that moves a
  plan's dates moves its course and adds no row. Stopping such a plan records
  the course from the same start. To check: `pytest -q
  mirobody/tests/test_medication_history.py`, and with a database
  `pytest -q mirobody/tests/test_postgres_regressions.py -k apple_imported`.

- **The 100-question benchmark still failed correct answers by where they
  put the label.** Reviewing three runs by hand overturned 26 automatic
  failures, and 25 were the scorer: a table row "Excess above the upper limit
  | 24" bound 24 to "limit"; "ALT was 74 U/L and AST was 62 U/L" bound 74 to
  AST; "AST ÷ ALT = 0.84" never named the `AST/ALT` ratio; "Your hemoglobin
  was 158 g/L, which converts to 15.8 g/dL" and "これを換算すると、147 g/L は
  14.7 g/dL" lost the subject after the first clause; "Five recorded
  entries", "the direction is down", "每日 1 次" and "75 µg" were not read
  as 5, a decrease, `1次` and `ug`. The scorer now reads the first value after
  a colon with the label that opens the text before it, each part of an
  "A … and B …" clause on its own, a slash in a label as `÷` too, and, for a
  fact with no rival label, a line that names the subject and no other test
  as a whole, a clause that repeats one of its values or opens with
  "this"/"これ" as continuing it; it reads counts written as words before a
  counted noun, "down"/"drop" as a decrease, and the signed value as the
  direction when the question asks for the signed change. A year and month
  ("2026 年 7 月") now give the days after them their year. The 26th was a
  cite to a row id no tool showed, and still fails. Questions and expected
  facts are unchanged, so saved results rescore with `score.py`; rescoring
  every saved run turned no pass into a failure.
  `tests/agent/test_local_eval_contract.py` pins each reading beside a wrong
  answer that still fails.
- **The benchmark read a reading shown in its reader's unit as missing.**
  Since #390 an English account sees a report's 62 µmol/L creatinine as
  0.701 mg/dL and its 6.24 mmol/L glucose as 112 mg/dL. `load.py --verify`
  still compared the printed rows with the shown numbers, so on a 2026-12-08
  run it found 376 of the 13 documents' 429 rows, with 107 "extra"; read by
  what they printed, the same stored rows are 425 found and 58 extra. An
  answer giving the 112 mg/dL the tool showed failed a 6.24 fact. A document is now checked against the
  records API's `printed` number, unit, range and code, and a number fact
  also passes as a value the tools showed for a coded reading when that value
  converts back to the fact (`standardize.display_unit` for each reader,
  `units.convert_value`) within its tolerance and the shown rounding; the
  answer still has to bind it to the fact's label. Rescoring all 1,540 saved
  answers changed one verdict, that glucose answer.
- **The benchmark failed five more kinds of correct answer.** The
  2026-12-08 runs of the three local sizes and two candidates repeated them:
  a genotype written under its own heading after a list naming the locus
  ("- rsID: rs671", then "- 生のコール値は **GA**"); a mean on a line of its
  own with no label before the colon ("**所有已记录数值的平均值：77.7 mmHg**");
  a difference written with its sign ("差值约 −554 步/天"); a change worked
  out in the reader's unit (131 − 112 = 19 mg/dL for a 1.01 mmol/L glucose
  change) and "the ratio of AST to ALT is 0.838"; and absence said another
  way ("I do not have a weight reading recorded", "does not necessarily
  mean", "在參考上限的下方"). A genotype is now the locus's when the answer
  names that locus and no other; an unlabelled line that opens with an
  attribute word continues the last subject while no other test has been
  named since; a difference, magnitude or excess may carry its direction's
  sign, while a "change" and a "signed change" keep theirs; a difference may
  be worked out from two readings of one test the answer quoted in the unit
  the tools showed, within both readings' rounding; "A to B" names `A/B`;
  and the phrasings are read. Rescoring all 1,673 saved answers turned 27
  failures into passes and no pass into a failure; each of the 27 was read
  and is correct, though one is a sleep total that passes on its rounded
  "≈ 47.6 hours", a question review already sets aside because the tool
  gives whole minutes. `tests/agent/test_local_eval_contract.py` pins each
  reading beside a wrong answer that still fails.

- **Names Indian lab reports print now resolve, and a capital `RATIO` no
  longer answers the dialysis ratio** (#416). Thyrocare prints names in
  capitals, and a trailing `RATIO` split off as an abbreviation whose answer
  was 54456-9, the urea reduction ratio, so `SGOT / SGPT RATIO`,
  `HDL / LDL RATIO`, `CHOL/HDL RATIO` and the other capital ratio names got a
  dialysis code. `ratio` alone now names no test, so a capital ratio that no
  row names is a miss instead. 33 rows cover names as Thyrocare, Dr Lal
  PathLabs and Apollo print them: of 31 such names, 20 answered nothing and
  10 answered another test (`Gamma GT` a tuberculosis interferon assay,
  `AVERAGE BLOOD GLUCOSE (ABG)` a shunt volume), and `LDL CHOLESTEROL -
  DIRECT` got the calculated LDL. `test_engine_coverage` is 803/803. To
  check: `mirobody resolve "SGOT / SGPT RATIO" "Gamma GT"` answers 1916-6
  and 2324-2. Contributed by @sham-2510 (#417).

- **The second pass of a repeated DST hour was filed on the previous day.**
  `series.local_date` compared the displayed hour and minute with the window,
  so in America/New_York on 2024-11-03 a window of 01:30 put 06:15 UTC (the
  second 01:15) on 2024-11-02, even though that instant sits inside
  2024-11-03's own `day_bounds_ms`. The timestamp is now compared with that
  date's opening instant. The first 01:15 stays on the 2nd. An ordinary day
  still splits at the window, and a window inside the spring-forward gap
  still files 03:00 on the transition day: 02:30 does not exist, and 03:00
  has always stayed on the 10th. `standardize.local_day` calls `local_date`,
  so it follows. To check: `pytest -q mirobody/tests/test_local_day.py`.

- **Medication instructions could take their dose from the last digits of an
  amount.** `½ tablet daily` read as two tablets daily, `.5 mg` as 5 mg,
  `1,000 mg` as 0 mg, and German `1.000 mg` as 1 mg. The text grammar now
  refuses fractions, mixed numbers, leading-dot decimals, comma-formatted
  amounts and thousands grouped by spaces, apostrophes, one dot (`1.000 mg`)
  or repeated dots. `一片半` is refused; `半小时` after a tablet count is half
  an hour, so `每次1片 半小时后服用` stays one tablet. A text-only FHIR dosage
  keeps refused text and stays unscheduled. `0.5 tablet`, `Digoxin 0.125 mg`
  and `vitamin D3, 400 IU daily` still parse. Known limit: `omega 3 500 mg`
  and `Take 1 500 mg tablet` are refused too, because a single digit before
  three digits cannot be told from `1 000`.

- **An impossible timezone offset could stop a reading from being saved.**
  The offset is now checked before the reading is placed. A reading with
  `GMT+25:00` or `+05:60` uses the person's timezone and records `tz_source` as
  `user-default`.

- **Several large photos uploaded at once ran a small host out of memory
  (#408).** `render.fit_image` and `extract.downscale_image` decoded every
  photo at full size (a 48-megapixel JPEG is about 146 MB as RGB, before the
  resize buffers), and each upload decoded on its own thread. On a 2 GB
  ARM64 host, ten phone photos (66.6 MB) ran for three minutes and the
  kernel killed the app. A JPEG is now decoded with Pillow's `draft()` at
  the largest 1/2, 1/4 or 1/8 scale that stays above the target edge, and
  all Pillow decoding runs on a two-thread pool (`render.run_image_decode`).
  Holding concurrency at two on the default pool still reached 670 MB on
  glibc, because each of its threads kept a malloc arena. The same ten
  photos now finish in 11 s, with a 270 MB peak. Ten concurrent fits of one
  10 MB 48 MP JPEG peaked at 2.48 GB before and 0.40 GB after. The fitted
  image keeps its size. To check: `render.fit_image` on a 6048×8064 JPEG
  returns 1152×1536, and `pytest mirobody/tests/test_image_downscale.py`
  passes.

## 1.6.4

### Upgrade notes

- **One new index, added on start; run one command afterwards.** Upgrade a
  Docker install with `git pull` and `./deploy.sh`, with the same
  `COMPOSE_PROFILES` it was started with; it pulls
  `thetahealth4mirobody/mirobody:1.6.4`. The schema replay at start adds one
  index (`idx_th_check_result_observation`) and changes no table. Then run
  the `recode` the next note describes, once.
- **Run `mirobody recode` once after upgrading (#382).** A stored
  reading's comparison pair (`value_canonical`/`unit_canonical`) is
  computed when it is written, and several unit rules below changed: the
  molar-mass bridge, `[IU]`, katal, and units with an annotation or a
  parenthesised time. `recode` now rewrites a pair that today's rules
  compute differently, under the cause `recode-units`. Statistics no longer
  read the pair (#390, below), but the day election still does. The Docker
  image does not run it on start: `docker compose exec mirobody mirobody
  recode`, or `mirobody recode` in a source install. A second run changes
  nothing.
- **A coded indicator is shown in the reader's units, not in the unit a
  person's reports printed most often (#390).** English reads US units
  (glucose and creatinine in mg/dL, hemoglobin in g/dL, weight in lb);
  Simplified Chinese, Russian and the English of SI regions (en-GB, en-AU
  and others) read SI units (glucose in mmol/L, creatinine in umol/L,
  hemoglobin in g/L, weight in kg); Japanese, Traditional Chinese and every
  other language read US practice in metric (mg/dL, but kg and cm). An MCP
  client always gets the series' reference unit. A person whose interface
  is English and whose reports all print mmol/L now sees mg/dL, and there
  is no per-person setting yet (docs/roadmap.md).
- **An international unit no longer converts to an enzyme unit (step 1 of
  #390).**
  - An enzyme one lab prints in `IU/L` and another in `U/L` (ALT, AST, ALP,
    GGT, LDH, CK) was one series in one unit. The two units no longer
    convert, so the readings printed in `IU/L` are marked `unit_differs` and
    counted by no statistic of a series read in `U/L`, LOINC's unit for all
    six; a person whose readings are all in `IU/L` still reads them in it.
  - The device catalogue declares 158 metrics in an `[IU]` unit, three of
    them enzymes (`alkalinePhosphatase`, `gammaGlutamylTransferase`,
    `lactateDehydrogenase` in `[IU]/L`, where LOINC's own example is `U/L`)
    and 122 of them allergen IgE in `k[IU]/L`. A reading that arrives for
    one in `U/L` or `kU/L` is no longer converted to the catalogue's unit:
    `quality.reconcile_unit` admits it in its own unit as `unverified_unit`,
    and a typed reading in `U/L` is not held to the metric's range.
- **A finding changes only when its file is read again (#402–#405).** The
  word-for-word check, a printed range moved out of a value, an opening
  sentence given back and a summary's verdict folded into its exam all
  happen when a file is read. A file read before keeps what was stored,
  with no verdict, until you choose 重新处理 on its row in 数据 › 文件
  (`POST /api/v1/data/reprocess-file`), which erases that file's readings
  and reads it again from the stored file.

### Added

- **`mirobody init`: the full stack with Docker alone, no git and no source
  tarball.** The image held only the app, so every documented route fetched
  `compose.yaml` and `deploy.sh` from the repository first. `compose.yaml`
  copied on its own started, but with the publicly known config-encryption
  key and the default database password, and Docker made a directory at
  `docker/empty-config.yaml`, which the app logged as an unreadable config.
  The image now carries `compose.yaml`, the five files it mounts and the
  opt-in `compose-python.yaml` (`/app/stack`), and `docker run --rm --user
  "$(id -u):$(id -g)" -v "${PWD}:/out" thetahealth4mirobody/mirobody mirobody
  init /out` writes them into a folder with a `.env` of new per-install
  secrets (`PG_PASSWORD`, `PG_ENCRYPTION_KEY`, `DATABASE_DECRYPTION_KEY`,
  `CONFIG_ENCRYPTION_KEY`, `JWT_KEY`, `SETUP_TOKEN`, 32 random bytes each, as
  `deploy.sh` makes them for a new install), `MIROBODY_ENV_FILE=./.env` and a
  Compose project name of its own (`COMPOSE_PROJECT_NAME=mirobody-…`), then
  prints the setup link; `docker compose up -d` starts the stack. The project
  name is there because Compose names a project after its folder: two folders
  called `mirobody` would be one project, and `docker compose up` in the
  second would recreate the first one's containers on its database volume.
  An existing `.env` is never
  changed, because a new key against an existing database leaves it
  unreadable; init names what such a `.env` lacks instead. The stack files
  are replaced when they differ, so `docker pull` and the same `init` is the
  upgrade. The secret list now lives in `deploy.sh` and in
  `mirobody/stack.py`: `deploy.sh` runs where no image may exist yet (it can
  build one) and init where only the image does, and a test fails when the
  two lists differ, as it does when compose.yaml mounts a file the image does
  not carry. To check: in an empty folder, the `docker run` line above, then
  `docker compose up -d`; the printed setup link opens the model choice.
  docs/quickstart.md, "With Docker only", has the route.

### Changed

- **A coded series is read in one unit decided by the vocabulary and the
  reader's language, not by the person's own reports (#390).** The unit
  was the one a person's reports printed most often
  (`units.pick_display_unit`): two glucose readings in mg/dL and two in
  mmol/L tied, the newest won, and one more reading turned a whole history,
  its chart and the model's next answer into the other unit. Two people saw
  one indicator in two units, and statistics read each row's stored pair
  while the raw rows converted its printed number, so a pair written under
  older rules made one reading two numbers (a BUN's 14 mg/dL as 2.33 and
  5.00 mmol/L). Now `standardize.unit_spec` gives each series a reference
  unit: the first example unit of its member LOINC ranks most commonly
  ordered (`res/loinc/common_test_rank.tsv`, generated from the LOINC
  release, because the bundle keeps the rank only in four tiers). It also
  gives the unit each reader sees, by profile: `us` for English, `si` for
  Simplified Chinese, Russian and SI-region English, `metric` for the
  rest, and `reference` for MCP. The `si` profile shows g/dL as g/L, cell
  counts per litre, and a mass concentration in moles where SI reports
  that analyte by substance; ECG intervals show in ms for every human
  reader. A value is named by the code that holds its unit (5.6 mmol/L of
  glucose is 14749-6, not 2345-7). Every view converts each reading's
  printed number by today's rules, as an exact fraction applied in SQL
  `numeric`: 25,200,000 ms is 7 h, not 6.999999999999999, which a ">= 7
  h" band used to leave out. A converted reading is written with the
  significant figures its report printed, three at least, and every
  statistic counts it as that number: 69.2 kg read in pounds is 153 in a
  raw row, in `latest` and as the mean of a day it is alone in, where the
  release test first saw 153 beside 152.56. A series none of whose
  readings convert to that unit (albumin by moles, with no molar mass)
  keeps the person's unit; an uncoded series keeps the frequency rule. To
  check: in Chinese
  the web shows a glucose series in mmol/L and in English in mg/dL,
  `standardize.display_unit("718-7", "si").unit` is `g/L`, and an MCP
  `query_health_indicators` call answers in `mg/dL` whatever language the
  client sends.

### Fixed

- **Capillary glucose, cortisol, vitamin D, testosterone and C-peptide did
  not convert between mass and moles (#382).** `units.MOLAR_MASS` listed
  42 LOINC codes, so 20 of LOINC's 2,564 mass/moles code pairs converted,
  and a capillary glucose printed in mg/dL, g/L and mmol/L was three series
  of numbers of which a statistic counted one. The bridge is keyed by
  analyte now: `res/molar/analytes.tsv` holds 166 analytes (molar mass,
  formula, whether SI reports it by substance or by mass, and why a refused
  one is refused), and `res/molar/codes.tsv`, generated from the bundle by
  `scripts/molar_codes.py`, says which codes measure each; 4,156 codes
  convert. Every formula mass is checked against IUPAC 2021 atomic weights
  and every quoted clinical factor against the mass. A 24-hour urine rate
  converts too; a content (`ug/g`) still does not. The 42 masses that
  existed did not move. To check: `convert_value(95, "mg/dL", "mmol/L",
  loinc_code="32016-8")` gives 5.27, and `convert_unit(30, "mg/dL",
  "nmol/L", "10835-7")` refuses, naming the apo(a) isoform.
- **`mirobody recode` left a stored comparison pair stale for good
  (#382).** It compared a row's code, series, release and decision, none of
  which moves when a molar mass or a factor does. It now compares the
  stored pair too, rewrites one that today's rules compute differently,
  and records the cause `recode-units` in `th_coding_history`. To check:
  after an upgrade, `mirobody recode` reports the rows it changed, and a
  second run reports none.
- **A finding was stored as the extraction model wrote it, and read back
  as the report's words (#402, #405).** A descriptive value (imaging, ECG,
  pulmonary function) was never compared with the document:
  `text_bears_out` answered "cannot say" for any value over 12 characters
  and ran for measurements only. A rewritten word, or one near-shape
  character (`開存` for `閉存`), landed silently, and the agent quoted the
  transcription as printed. A finding, and any other value that is prose,
  is now compared with the document's text word for word, line by line,
  ignoring spacing, punctuation and case (`indicator_store.text_holds`).
  The verdict is stored beside the row as a `th_check_result` row (rule
  `finding-verbatim`). It is not `llm-unverified`: a reworded paragraph is
  still the report's finding. Raw rows, `latest`, records and the CSV export
  carry `verbatim` for a checked row only. The agent's table marks a
  reworded finding `transcribed=yes`, with a note to summarise it rather
  than quote it, and the profile marks it "(transcribed)". A finding stored
  before has no verdict and reads as before. To check: upload a report
  whose findings the model rewords; `query_health_indicators` answers that
  row with `"verbatim": false` and one copied exactly with `true`, and the
  records CSV export has the same column.
- **A finding lost its opening sentence or gained its printed range
  (#404).** The model read a paragraph's first sentence
  (`両側上肢動脈超音波ドプラ検査。`) as a title, because it repeats the row's
  name, and dropped it; and `（基準：正常）` printed after the finding was
  glued onto the value instead of going to the range. Both rules were in
  the prompt only. The store now moves a labelled range in brackets at the
  end of a value (`（基準：…）`, `(Reference range: …)`, `（参考范围：…）`,
  `（參考範圍：…）`) to `reference_range` when that is empty or says the
  same; the bracket must close with its own kind and balance
  (`normal (adult)` is one range, `（基準：正常)` is left alone). A finding
  printed exactly once in the document gets back, copied from the text, the
  sentence right before it on the same line when that sentence names the
  exam, and a labelled range printed right after it on that line when the
  model dropped the range from both fields. A bracket with no label
  (`（右）`, `(CT)`), a conclusion two exams share and a sentence on a line
  of its own stay as extracted. The bracket, printed-once and same-line
  rules, the range from the text and their test cases come from #406, by
  pinjun99. To check: the issue's text-layer PDF stores the whole paragraph
  with `ref_text` `正常`, and its verbatim check passes.
- **A check-up summary's verdict on an exam was stored as a second
  indicator (#403).** A report printing `肺機能検査（PFT）：異常を認めません。`
  among its findings and `肺機能検査（PFT）正常。` on its summary page stored
  both: 21 to 55 extra rows per check-up on the reporter's sample, a
  conclusion an agent could quote as a reading, and a series no test owns.
  A verdict (no number, no longer than a result word) now folds into the
  finding row that names the same exam (`肺機能検査（PFT）`, `肺機能検査` or
  `PFT`), on the same day or undated. Its words go to the finding's notes,
  and its range and status fill the finding's when empty. A finding under
  another name (`甲状腺右葉結節` beside `甲状腺`) stays its own row, as do a
  row with a number and a pair of lab rows. To check: the two-section
  report stores one row for the exam, valued with the findings paragraph.

- **`[IU]` converted 1:1 to the enzyme unit `U`, and through it to katal
  (step 1 of #390).** `units/convert.py` gave `U` and `[IU]` one dimension,
  so `convert_value(5, "[IU]/L", "U/L")` answered 5.0 and, since katal reads
  as `U` (#384), `convert_value(5, "[IU]/L", "ukat/L")` answered 0.083: a
  catalytic activity for an FSH that has none. UCUM §24 makes an arbitrary
  unit commensurable with nothing but itself, because an international unit
  is defined per substance by a reference preparation. `[IU]`, `[arb'U]`,
  `[beth'U]` and the three phospholipid units are now each a dimension of
  their own: `u[IU]/mL` still converts to `m[IU]/L`, `[arb'U]/mL` now
  converts to `[arb'U]/L`, and none converts to `U`, to `kat` or to another
  arbitrary unit. Katal and `U` convert as before. A reading in `[IU]/L`
  now stores its canonical pair in `[IU]/L`, not `U/L`. An enzyme printed in
  `IU/L` is still coded (the unit gate admits `IU/L` on a catalytic code);
  what it no longer does is convert to a `U/L` reading of the same enzyme,
  which the upgrade notes spell out. `quality.reconcile_unit` now compares
  every family each unit admits rather than its primary one, so `kU/L`
  against a metric in `k[IU]/L` is admitted unverified instead of reported
  as a dimension conflict. To check: `convertible("[IU]/L", "U/L")` and
  `convertible("[IU]/L", "ukat/L")` are `False`, and
  `convert_value(1, "ukat/L", "U/L")` is still 60.0.
- **A unit LOINC writes with an annotation, a parenthesised time or two
  divisions had no dimension (step 1 of #390).** `units.scale` split a unit
  at its first `/` and each side at `.`, so `mg/(24.h)` normalized and then
  converted to nothing, `mL/min/kg` likewise, and an annotation was not
  read at all: `normalize_unit("{ratio}")` and `scale("{#}")` were `None`.
  Of the 871 quantitative series that hold a LOINC top-2000 code, 36 had an
  example unit this engine could not read (`{Index_val}`, `{ratio}`,
  `{M.o.M}`, `{INR}`, `U/U`, `mg/mg{creat}`, `[GPL'U]`). A unit is now read
  by UCUM's grammar, the one the shipped UCUM table is already checked with:
  left to right, a parenthesised term as one divisor, an annotation as the
  unit 1. `mg/(24.h)` converts to `g/(24.h)`, `mg/d` and `mg/h`; `{ratio}`
  and `{#}` are dimensionless; `mg/g{creat}` is `mg/g`. A bare annotation
  normalizes to itself and has no LOINC property, so the unit gate reads it
  as no evidence, as it did when it was unrecognized. `U/U` (AST/ALT),
  `mg/mg`, `g/mmol`, `/(24.h)` and the phospholipid units `[GPL'U]`,
  `[MPL'U]`, `[APL'U]` join the unit table, which is 345 units over 60
  properties (the docs said 331 over 59; it was 338). All 36 series now
  have a readable example, and 58 units already in the table gain a
  dimension. No factor that existed changed. A reading in one of those 58
  units now stores a canonical pair in base units (`150 mg/(24.h)` is
  `(1.736e-06, "g/s")`, a step count is `(8000, "1")`); a row stored
  before converts on read (#390), and `mirobody recode` refreshes its pair
  (#382). To check:
  `convert_value(0.2, "g/(24.h)", "mg/(24.h)")` gives 200.0,
  `scale("{ratio}")` gives `((), 1.0)` and `normalize_unit("U/U")` gives
  `"U/U"`.
- **Three body and report names answered another test.** A bare `Skeletal
  muscle` from a scale was coded 13931-1, a striated-muscle antibody; it now
  abstains, as `Skeletal Muscle Mass` and `骨骼肌` already did. `胸围` was
  59074-5, a heart over thorax ratio from a fetal ultrasound, and is now
  8279-2, chest circumference (`胸圍`, `胸囲` and `Chest Circumference` too).
  `PBG` was 12916-3, porphobilinogen synthase, which is neither the
  postprandial blood glucose a Chinese report means nor porphobilinogen, and
  `餐后血糖(PBG)` was refused because its two halves then disagreed. `PBG` is
  now a known tie between post-meal glucose and porphobilinogen: both are
  concentrations, so the bare abbreviation is refused with any unit, and a
  name printed beside it decides (`餐后血糖(PBG)` 16915-1, `Porphobilinogen
  (PBG)` 17474-8). The refusal of a tied
  abbreviation now says a unit or the full name settles it, where it said
  only a unit can. Two answers are lost on purpose: a bare `PBG` in `U/L`,
  which answered the synthase, and `Urine PBG`, which answered that blood
  code for a urine sample; `PBG synthase` still answers 12916-3. Names that
  answered nothing now answer: `Body Fat %`, `Body Fat(%)`, `体脂%` and
  `体脂(%)` are the percentage (41982-0), a bare `体脂` is settled by its unit
  as `Body fat` is, and `Waistline` is waist circumference. No other answer
  moved across the 23,074 names the alias tables hold. To check: `mirobody
  resolve "胸围"` prints 8279-2, and `mirobody resolve "PBG"` refuses naming
  16915-1 and 2811-8. A reading stored under one of the three old codes
  keeps it until `mirobody recode` runs.
- **A Markdown or text file previewed blank in dark mode (#394).** The file
  viewer shows a `.md`, `.txt` or `.csv` as plain text in a frame with a
  white background. With the system in dark mode the browser draws plain
  text white on a transparent canvas, and because the frame took the page's
  dark scheme that canvas stayed transparent over the white: the file was
  there, white on white. The frame is now `color-scheme: light`, so in dark
  mode Chrome and Safari paint the document's own dark canvas behind the
  white text; light mode is unchanged (black on white), and Firefox, whose
  plain-text view stays black on white, was never affected. Web client
  thetahealth/mirobody-web#43. To check: with the system in
  dark mode, open a `.md` from the Data page; its text is readable.
- **A `.txt` note was listed as GENETIC on the Files page.** The listing
  called every `text/plain` upload `genetic`, so a note of blood-pressure
  readings showed the genotype label although it was filed and processed as
  a report. A genotype export is told apart by the scene it is filed under,
  which the listing already checks first; any other `text/plain` row is now
  `text`, as a `.md` was. Only the label changes: processing never read it.
  To check: upload a `.txt` note on the Data page; its type reads TEXT.
- **The AST/ALT ratio coded nothing as most Chinese reports print it
  (#234).** `AST/ALT` and `天门冬氨酸/丙氨酸氨基转移酶` already answered 1916-6.
  With `比值` or `比` after them, in the `谷草/谷丙` shorthand, with both
  enzymes spelled out (`天门冬氨酸氨基转移酶/丙氨酸氨基转移酶`), or as
  `AST:ALT`, `AST/ALT ratio` or `De Ritis ratio`, the reading stayed in a
  series of its own beside the coded one. These now code to 1916-6, and the
  reverse order (`谷丙/谷草`, `ALT/AST比值`) to its own code, 16325-3. The
  7,354-case resolver benchmark codes every other case as before. Readings
  stored before keep their coding until `mirobody recode`. To check:
  `mirobody resolve 谷草/谷丙比值` answers 1916-6.
- **Common Chinese report lines coded nothing, and a printed specimen could be
  ignored.** On MedRepBench's Chinese lab reports 46% of printed readings
  coded nothing. The rules now say which kind of variation each one handles
  (`docs/standardization.md`, "How a printed line varies"): a space inside a
  Chinese word (`游离甲状 腺素`), a leading `★`, `*` or row number
  (`24.血小板压积`) and a Latin letter for a Greek one (`a-淀粉酶`) are folded
  away; `比率` after a cell name and `百分率` answer the fraction even with no
  unit (`中性粒细胞比率`), and `数目` is a count word; a specimen word before
  the name (`血清`, `血浆`, `全血`, `尿`, `serum`, `plasma`) keeps the answer
  in that specimen, so `serum glucose` and `血清葡萄糖` answer 2345-7 rather
  than glucose in blood (2339-0), and `尿肌酐 8000 umol/L` answers 14683-7.
  `尿酸`, `尿素` and `尿胆原` are words, not urine plus the rest, and are not
  split. 43 rows in `resolver_overrides.tsv` cover names the index lacks
  (`癌胚抗原`, `大型血小板比率`, `红细胞分布宽度标准差`, `胆碱脂酶`). Unit
  spellings OCR or a keyboard bent (`mmol/1`, `mlU/ml`, `X10^9/L`, `E+9/L`,
  a bare `S` for seconds, `/LP`) parse as the unit they are, and only when
  the repair parses. Coded readings went from 53.8% to 59.8% and recognized
  units from 86.2% to 90.7%; on the 7,354-case set two answers changed, both
  to the expected code (`癌胚抗原`, `血清葡萄糖`). Four lines that coded
  before now need input, because their unit now parses and contradicts the
  name's code (`上皮细胞 /LP` had answered epithelial cells in blood). To
  check: `resolve("serum glucose").loinc` is 2345-7 and
  `normalize_unit("mmol/1")` is `mmol/L`; `test_variation_types.py` holds
  one class per kind.
- **An enzyme printed in `µkat/L` was never converted to `U/L` (#383).**
  ALT, AST and ALP from a Nordic lab (`ALT 0.50 µkat/L`) coded to the same
  LOINC code as a `U/L` report (1742-6, 1920-8, 6768-6), but kept
  `ukat/L` as its canonical unit and its printed value, so one series mixed
  values that differ by a factor of 60. The unit parser already read
  `µkat/L` and `μkat/L` as `ukat/L`; the converter had no factor for katal,
  so `convert_value` returned `None`. Katal now converts on the enzyme-unit
  scale (UCUM: kat = mol/s, U = umol/min, so 1 ukat = 60 U), for `kat`,
  `mkat`, `ukat`, `nkat` and `pkat`, bare and per litre. A newly coded
  `1 µkat/L` ALT stores `(60.0, "U/L")`, as `60 U/L` does. A reading
  stored before converts on read (#390), and `mirobody recode` refreshes its
  stored pair (#382). To check:
  `convert_value(60, "U/L", "ukat/L")` gives 1.0 and
  `convert_value(1, "ukat/L", "nkat/L")` gives 1000.0.
- **A health app's screenshot stored nothing with the local models.** With
  no key, GLM-OCR read a smart-scale screen's text, but MiniCPM5-2B answered
  it `non_health_related` with no rows (9 of 9 runs, on 1.6.2's prompt as
  well), so the card's 当前体重, 体脂率 and BMI were lost. The table rules
  now read a row of dashboard cards, each cell a name and its value as
  GLM-OCR lays it out (`当前体重 76.2kg`), when every cell of the row is one
  and its name alone names an indicator; a goal, a starting value or a date
  on a card is skipped. Reading the card made the small model read the rest
  of the screen, and there it filed the weight chart's values under every
  tab (5.8 wrong points a screen) and stored the goal weight: on a screen
  with a card and a tab bar and no tab marked `[selected]`, a model's row
  named after a tab, a goal or a start is now dropped. The six screens in
  `demo/screens/` store the card's three figures and nothing else in 18 of
  18 runs. A cloud OCR that marks the selected tab is unaffected (DeepSeek:
  card 3.00 of 3 and chart 6.67 of 7 against main's 2.92 and 6.75, no wrong
  point either way); the table rules read the same rows as before on 14
  real and demo reports and 336 stored OCR pages. The chart's points still
  need a marked tab (docs/roadmap.md). To check: upload
  `demo/screens/scale_tab_fat.png` with no key; the Data page shows
  当前体重 76.2 kg, 体脂率 27.8 % and BMI 25.6, and no 目标体重.
- **Checkup names ending in `检测`, RDW-SD and the other spellings in #234
  code; words that are no test stop coding.** `尿酸(UA)检测`, `甲胎蛋白AFP检测`
  and `钾K检测` coded nothing while their `测定` forms resolved. Stripping
  `检测` as `测定` is stripped was no fix: it is also the general word for
  testing, and over 145 `检测` names in a checkup corpus it coded 20, about
  half wrongly (`心血管检测` as a SOFA score, `实验室检测` as a VDRL titre). A
  name ending in `检测` now codes when what is left is a name and its own
  abbreviation that agree, or when a row names the whole spelling
  (`肌酐检测`); a bare one stays uncoded. `β2-微球蛋白β2-MG` answered
  magnesium and now answers β2-microglobulin, and `钾K`, `钠Na`, `氯Cl` and
  `磷P` code as `钙Ca` already did. RDW-SD (`RDW-SD`, `红细胞分布宽度-SD`,
  `红细胞分布宽度-标准差`) coded nothing and is 115742-9 in fL, apart from
  RDW-CV's 30385-9 in %; a bare `RDW` printed in fL goes to the SD code,
  and RDW-SD printed in % is refused. `白球蛋白比值`, the four `…细胞比值`,
  `平均红细胞Hb量`, `平均红细胞Hb浓度`, `尿素：肌酐`, `P-R间期` and three
  urine-crystal spellings code as their usual spellings do. `心血管`,
  `过敏原`, `实验室`, `疾病`, `疾控中心`, `超声`, `重复` and `DXA` refuse as a
  category rather than answer a code nothing printed asked for, and
  `丙肝抗体检测(HCV)` refuses rather than answer the HCV viral load.
  `name_key` is unchanged: #370 stripped these words there, which merged
  `血型(ABO)检测` with `血型(Rh)检测` into one stored key, and a test now pins
  it. Readings stored before keep their coding until `mirobody recode`.
  To check: `mirobody resolve 尿酸(UA)检测` answers 3084-1 and
  `mirobody resolve 心血管检测` answers nothing.
- **A negative reading after a comparator was stored as positive, and
  without its comparator (#380).** `<-2.5` was read as the comparator `<-`
  and the value 2.5. No comparator is spelled `<-`, so the stored row kept
  2.5 and nothing else: a DXA T-score printed `≤-2.5` became 2.5, and a base
  excess of `<-2.0 mmol/L` became 2.0 mmol/L. A sign after the comparator
  is now the number's sign, so `<-2.5` is `<` and -2.5 in
  `parse_value_unit`, in the stored row and in FHIR `valueQuantity`. On
  their own, `--5`, `+-5` and `<--2.5` used to read as 5 or 2.5 with the
  marks dropped; they are now kept as text. A file read before keeps its
  values until 重新处理. To check: `parse_value_unit("<-2.5")` gives
  `ParsedQuantity(comparator='<', value=-2.5, unit=None)`. Contributed by
  Chen-Yang Su.
- **The unit gate quarantined a glucose in mmol/L filed under a metric
  stored in mg/dL (#381).** `quality.reconcile_unit("mmol/L", "mg/dL", 5.6)`
  answered `unit_dimension_conflict`, the code for a temperature filed under
  a mass, while `convert_value` with the metric's code 2339-0 gives
  100.9 mg/dL: the gate never passed a code, so the molar mass that bridges
  the two units was out of its reach. `reconcile_unit` now takes the
  metric's code as an optional keyword, `loinc_code`
  (`shape_for(...).metric.loinc`), and converts across `units.MOLAR_MASS`
  with it. Without a code the answer is unchanged, since a mmol/L value
  admitted into a mg/dL series would be 18 times off. A consumer's decoder
  gains this only once it passes the code. To check:
  `reconcile_unit("mmol/L", "mg/dL", 5.6, loinc_code="2339-0")` gives
  `unit='mg/dL'`, `flag='unit_converted'` and a value of 100.89.
  Contributed by Chen-Yang Su.
- **The no-Docker install stopped at PostgreSQL on Debian 13 and Ubuntu
  26.04 (#375).** `scripts/install_native.sh` asked apt for
  `postgresql-16-pgvector`, which only Ubuntu 24.04 ships, so Debian 13
  (PostgreSQL 17) and Ubuntu 26.04 (18) ended with `Unable to locate
  package`. Adding the PostgreSQL project's repository to get the package
  was worse: its `postgresql` is the newest major, so pgvector landed beside
  a server that did not exist and the database step failed on a missing
  socket, or `CREATE EXTENSION vector` failed on the newer server. The
  installer now installs `postgresql` first and takes pgvector for the major
  version that package depends on, so server and extension always match, and
  it creates the role and the database on that version's `main` cluster and
  writes that cluster's port to `.env`. Both scripts used to start cluster
  16 and discard the error; `install_native.sh` now starts its own cluster
  and `scripts/start_native.sh` the one on `.env`'s `PG_PORT`, and a failure
  to start is reported and stops the script. Measured in fresh Ubuntu 24.04,
  Ubuntu 26.04 and Debian 13 containers, and Debian 13 with the PostgreSQL
  project's repository (PostgreSQL 19, pgvector 0.8.7): each reaches the
  data-bundle step with `vector`, `pg_trgm` and `pgcrypto` creatable in the
  new database. To check: on Debian 13, `scripts/install_native.sh` prints
  `PostgreSQL 17` and `pg_lsclusters` shows `17 main 5432 online`.

## 1.6.3

### Upgrade notes

- **No schema change; run one command afterwards.** Upgrade a Docker install
  with `git pull` and `./deploy.sh`, with the same `COMPOSE_PROFILES` it was
  started with; it pulls `thetahealth4mirobody/mirobody:1.6.3`. Then run the
  `recode` the next two notes describe, once.
- **Run `docker compose exec mirobody mirobody recode` after upgrading.** The
  vitamin D, hepatitis B serology, cystatin C, NT-proBNP, urine
  albumin/creatinine, lipoprotein(a) and the other names below now answer
  differently. Readings stored before keep their old code (or none) until
  `recode` moves them; every move is kept in the code history.
- **The same `recode` also moves a device's daily totals (#333 below).** A
  daily step count, floors climbed, distance, calories or sleep-stage total
  computed before this release is still filed under its generated storage
  key (`mirobody-device:dailyTotalSteps`); `recode` replays it under the
  source metric's own LOINC code and drops the stale `th_day_authority` row
  so election recomputes it. An `avg`/`min`/`max`/`last`-style daily figure
  (oxygen, heart rate) is unaffected: it keeps its own per-name identity and
  only gains a label.
- **Some readings change only when their file is read again.** An ECG's
  `HR`, `RV5` and `SV1` under their heading (#281), an ultrasound heading
  restated as its own row, a value a report restates without a date, a
  scanned page under a watermark text layer (#317) and a device screen's
  tab bar (#301) are read correctly from now on. A file read before keeps what was stored until you choose 重新处理 on
  its row in 数据 › 文件 (`POST /api/v1/data/reprocess-file`), which erases
  that file's readings and reads it again from the stored file.

### Added

- **An ECG's `HR`, `RV5` and `SV1` are coded under their heading** (#281
  item 3). They were stored, but each as a series named only by its
  abbreviation, under a `local:` key: nothing in the vocabulary answers them,
  and `observations.Draft.panel_text` existed with nothing filling it. The
  file extraction now keeps the section heading a row was printed under: the
  model returns it as `panel`, and the table rules take it from the one-cell
  row above a table's header, held over a repeated header and into a table
  that continues the page's panel, and dropped by a table that opens on a
  header of its own. What a page prints between two of its tables does not
  replace it: a footer (`第2页共3页`, `以下空白`), the hospital's name or the
  report's own title (`健康体检报告`, `Laboratory Report`); a title or a
  department that names the exam (`心电图报告`, `心电检测中心`) is the
  heading. A reading under an ECG heading (`心电图`, `心電圖`, `心電図`,
  `ECG`, `EKG`, `Electrocardiogram`) is coded from a new table,
  `res/loinc/panel_terms.tsv`, after a person's alias and before the
  resolver: `HR` is 8867-4, the code `心率` already resolves to, so the two
  spellings are one series; `RV5` 9995-2, `SV1` 10040-4, `PR` 8625-6, `QRS`
  8633-0, `QT` 8634-8, `QTc` 8636-3, the axis 8632-2, and their Chinese
  spellings the resolver misses (`P-R间期`, `QRS时限`, `电轴`). The same `HR`
  on a lab page, or with no heading, is not guessed. The printed unit is
  checked as the resolver checks its own answer, so `RV5 18 mm` (the paper's
  millimetres) needs input instead of taking a millivolt code. A file read
  before keeps its uncoded rows until it is read again (重新处理 in 数据 ›
  文件).
- **An Apple Watch ECG CSV is read by its header, not sent to a model**
  (#334). Uploaded through the web upload box, `electrocardiograms/
  ecg_YYYY-MM-DD.csv` (the header rows plus ~15,360 microvolt samples) went
  whole to the text model in up to three requests, and the one word that
  came back (`Classification: Sinus Rhythm`) was stored as an uncoded
  lab-report row named `Classification`, joining any other document that
  printed the same bare word. A new pure reader
  (`kernel/decoders/apple_ecg.py`) recognises the file by its header before
  any extraction starts (`AppleEcgHandler`, ahead of `documents.detect.kind`,
  the same precedent `GeneticHandler` sets) and reads the recording's rhythm
  classification only: `Name` and `Date of Birth` are read and discarded,
  and the samples are never parsed past. The reading is filed as a device
  reading (LOINC 8601-7, "EKG impression") under the watch's own recorded
  offset, under the catalogue name `ecgRhythmClassification` — never the
  printed word `Classification` — so it cannot join a lab report's series.
  `mirobody import apple` still skips the `electrocardiograms/` folder. To
  check: upload a `.csv` with that header shape; the Indicators page shows
  one labelled ECG reading, not a bare "Classification" series, and no
  extraction request is logged for the file.

- **The web client speaks Russian.** Its language switcher offered English,
  简体中文, 繁體中文 and 日本語, so a browser set to Russian got English. A
  Russian bundle now covers every string the page shows; in Russian, dates
  read DD.MM.YYYY and decimals take a comma, on screen only (what is stored
  and sent is unchanged). The date pickers and the other built-in widgets now
  follow the page's language in all five; Japanese and Traditional Chinese
  showed them in English before. To check: pick Русский on the sign-in page;
  the page declares `lang="ru"`. Contributed by Denis
  (thetahealth/mirobody-web#39). A count reads in Russian's own plural forms
  («5 шагов», not "Thought for 17 seconds · 5 steps", thetahealth/mirobody-web#42).

- **The README in Russian.** The web client now has a Russian interface
  (thetahealth/mirobody-web#39), but the repository's front page came in
  English, Chinese and Japanese only. `README.ru.md` translates the English
  one, with Russian editions of its diagrams (`docs/images/*.ru.svg`); the
  guides it links are in English, and it says so. Its recordings are Russian
  too: the Ask demo asked in Russian, the resolve demo with `гемоглобин` and
  the first-run page (`docs/images/*.ru.gif`). The published-score and
  skills gates read it with the other three. To check: the language line at
  the top of every README links Русский.

### Changed

- **`[parse]` no longer installs `google-genai`, and `[app]` no longer names
  `boto3`.** The parse layer reaches Gemini through its OpenAI-compatible
  endpoint and imports neither SDK. `google-genai>=2.0.0` was there for the
  agent's `langchain-google-genai`, so the floor moved to `[agent]`; `boto3`
  was declared for a Bedrock client builder that no longer exists, and
  `[app]` still installs it under aioboto3. An `[agent]` or `[app]` install
  gets the same packages as before. To check: in a clean environment,
  `pip install 'mirobody[parse]'` installs neither, and
  `import mirobody.documents.extract` works.

### Fixed

- **A value a report restated without a date was stored a second time.** A
  check-up book whose rows print several dates keeps each row's own date,
  and the in-document dedupe compared only rows with the same date. A local
  model read the conclusion page's `BMI` (no date) beside the table's
  `体重指数BMI` (dated), one value, and both were stored under 39156-5, so
  the chart showed two equal points on one day. A row with no date of its
  own now matches a dated row with the same value and analyte, and the
  stored row keeps that date; two dated rows still need the same date, so a
  log's same weight on two mornings stays two readings. Found by the 1.6.3
  release test on a real check-up book; a file read before keeps both rows
  until it is read again (重新处理 in 数据 › 文件).

- **A device-app screenshot's reading was coded against the lab vocabulary,
  never the device catalogue** (#301). `observations.coding_for` consulted
  the catalogue only for a device sync (`source_kind == SOURCE_DEVICE`); a
  screenshot still arrives as a file, and `indicator_store` filed every file
  under `MODALITY_LAB`, so `脂肪`/`肌肉` from a smart scale's screen were coded
  the lab way. A row the extractor marked `wearable` (`detection_method`) now
  also consults the catalogue, after a person's own alias and before the
  lexical resolver, and is stored `MODALITY_DEVICE` instead of `lab-report`
  — unless the text does not bear out its value, which still outranks it
  (`MODALITY_UNVERIFIED`). A lab row that merely shares a word with the
  catalogue (`sodium`, `cholesterol`) is unaffected: the branch only fires on
  `wearable`. How to tell: code a `wearable` `sodium` row and a `laboratory`
  one of the same name and unit; only the first lands on the catalogue's own
  identity instead of serum sodium (2951-2).

- **One card value repeated on several screenshots of one upload was stored
  once per file, not once per upload** (#301). A reading's identity never
  carries anything about which screenshot it came from beyond `source_ref`
  (one per file), so a smart scale's weight card, printed again on two more
  screenshots of the SAME upload, landed as three visible rows.
  `observations.retract_batch_duplicates` sweeps one upload batch's visible
  readings (`th_files.created_source_id`) once a file of it finishes
  extracting, groups them by name, value, unit and time, and retracts every
  row but the earliest when more than one file wrote the same one — never
  deleted, the same mechanics as every other sweep here. A re-upload in a
  separate batch, and two different values in one batch, are both left
  alone. A prerequisite: a screenshot with no printed date fell back to "now"
  per file, a few seconds apart from its siblings; `report_date` now resolves
  that fallback once per batch, so siblings land on the same instant and the
  sweep can tell them apart as one reading. How to tell: upload three
  screenshots carrying the same card value in one message; only the first
  stays visible on the Data page.

- **The agent could read a number straight off an attached picture and
  present it as a recorded reading** (#301). `read_file` is multimodal and
  reaches `/uploads/` and `/library/`; when only one point of a chart had
  been stored, nothing stopped the model from reading the rest off the image
  itself — a second extraction path, with no resolver and no checks, able to
  disagree with the indicators page about the same day. The prompt now says
  a reading's value comes from `query_health_indicators`; a number seen only
  in a picture is said to be read from the picture, unchecked, never
  presented as a recorded value.

- **GLM-OCR's un-selected tab bar was read as a reading's own name** (#301,
  partial). The `[selected]` rule the OCR and extraction prompts carry (fixed
  earlier for #301) never reaches GLM-OCR, which takes fixed task prompts
  only, so a device screen's tab bar still comes through whole (`体重 | 脂肪 |
  肌肉`, `体重丨脂肪丨肌肉`). `indicator_extractor.names_a_reading` now drops a
  name that splits into three or more segments (on `|`, `｜`, `丨`, `/` or a
  space beside a Chinese, Japanese or Korean word) where at least two
  independently resolve as their own indicator, the device catalogue or the
  lexical vocabulary — a two-way split is as often a printed ratio
  (`LDL/HDL`, `E/A`) as a tab bar, so it is left alone. A space between two
  English or Russian words is a word break, not a divider: split there, the
  guard dropped `Systolic Blood Pressure`, `Resting Heart Rate` and two more
  of the demo checkup's nine rows, and 23 benchmark names.
  `test_no_benchmark_name_reads_as_a_tab_bar` holds every benchmark name to
  it. Still open: GLM-OCR itself cannot mark the selected tab, so a real
  value it reads under the wrong tab's name is not caught by this guard;
  and with the local models alone a device screen stores nothing at all,
  as on 1.6.2: MiniCPM5-2B reads GLM-OCR's text of it as non-health content
  (docs/roadmap.md, "A device screenshot with the local models").

- **A scale's `去脂体重`/`瘦体重` (lean body mass) and `活动消耗`/`消耗热量`
  (calories burned) now resolve instead of abstaining.** Both named a LOINC
  component with several codes tied at the same commonness rank — four for
  lean body weight (bare, Immersion, Skin fold, Calculated), five for
  calories burned (bare, in 24 hour, in 1 week, Machine estimate,
  Pedometer) — and `resolver_overrides.tsv` abstained rather than risk
  answering the wrong one. #357 (this release) gave `_pick` a rule that
  settles exactly this shape: when one candidate's own LONG_COMMON_NAME
  matches the lookup key exactly, it wins outright. Pointing the override
  at that bare name (`Lean body weight`, `Calories burned`) now resolves
  both families to the code that names neither a method nor a time window
  (91557-9, 41981-2); `Lean Body Mass`/`去脂肪体重`/`Fat-Free Mass`, which
  had no alias at all, get the same target.
  `test_engine_coverage_devices.py`'s floor is 63/63 again, and a check
  against the 638-case lab benchmark, both benchmark files, the health-
  record benchmark and a 7,354-term private eval set found no other
  answer changed. To check: `mirobody resolve 去脂体重 活动消耗`.

- **An ultrasound heading no longer reads back as a second organ.** One
  sentence under `双肾彩超` could extract as three rows — the heading
  restated as a row, the organ it describes (`双肾`) and a genuine second
  finding (`双肾结晶`) — because rule 8 told the model every conclusion row
  under a heading was its own indicator (#281 item 2). A FINDING row whose
  own name equals its panel heading, folded the same way
  `table_indicators._section` and `standardize.panels.panel_of` already fold
  one, is now merged into the first other finding row under that panel
  (`indicator_store._fold_title_rows`): its value and notes are appended,
  never dropped, and a lone title row with no sibling is left as written. A
  name that only resembles the heading is never folded on that account —
  `双肾结晶`, `甲状腺` and `甲状腺右叶结节` stay their own rows. The model
  writing the duplicate in the first place is still the prompt's job, which
  rule 8 was narrowed to ask for directly; this fold is the backstop for a
  model that does not comply.

- **The report spellings #357 left over resolve, and six answered another
  test.** mirobody-gen's generated names and abbreviations, checked one by
  one against their truth codes: 78 rows in `resolver_overrides.tsv`. Among
  them `GLU(U)` (urine glucose), `RBC (HPF)` / `WBC (HPF)` / `RBC/HPF`,
  `RBC(U)` / `WBC(U)` / `红细胞(尿)` and a bare `Urine RBC` / `Urine WBC`
  answered the BLOOD count, and `白陶土部分凝血活酶时间` the kaolin clotting
  time rather than the aPTT. A count per high-power field is now the
  microscopy code (13945-1, 5821-4), and a value in /uL or a qualitative one
  moves to its urine sibling by its unit; the `(U)` spellings follow the
  existing `尿红细胞` / `尿白细胞` rows. Also: `ABO grp`, `AGR`, `PChE`, `TCH`,
  `CREAT`, `BFM`, `Fg`, `FOL`, `GAlb`, `GLU0`, `IRI`, `LD`, `TTR`, `PG1`/`PG2`,
  `IP`, `RESP`, `RhF`, `TGL`, `PROT`, `MAU`, `WCC`, spirometry's `FEV1%P` and
  `FVC%P`, `高压`/`低压`, `直接反应胆红素`, `总三碘甲腺原氨酸`, the
  brachial-ankle pulse wave velocities and HPV-18. **ApoB:** a bare `ApoB`
  answered Apolipoprotein B-100 (1871-3) and `ApoB-100` an APOB gene-variant
  test (73748-6); `ApoB` is now the generic 1884-6 that labs order, and
  `ApoB-100` the B-100 code. Left as they are, on purpose: `RCC` and `VF`
  (also renal cell carcinoma and ventricular fibrillation), skeletal muscle
  (no LOINC code), the ECG and echo abbreviations (scoped to a heading), a
  bare `BILI` (total bilirubin, as every other spelling) and 25-OH vitamin D
  (1989-3 in every language since #323). Readings stored under an old answer
  move with `mirobody recode`. Benchmark 638 → 716; of 8,639 names and 223
  name-unit readings resolved before and after, only these 80 changed. To
  check: `mirobody resolve "RBC (HPF)" ApoB "GLU(U)"`.

- **Files served from `/files/...` could open slowly.** The endpoint split
  every binary file (images, PDFs and the rest) into one chunk per newline
  byte, thousands of chunks for a typical photo. It now sends the stored bytes
  in one response body (#360).

- **A Russian report's routine panel resolves.** Most of a Russian lipid
  panel did not: «Холестерин ЛПНП», «ЛПВП», «Триглицериды», «Общий
  холестерин» (that word order) and their spellings were unresolved, and so
  were «Гликированный гемоглобин», «Глюкоза натощак», «СРБ», GGT, LDH,
  lipase, total T3 and T4, PSA, LH, «МНО» and «АЧТВ». Seven answered
  something else: «Хлор» chlorine in water (now chloride, 2075-0), «ФСГ» the
  LH/FSH ratio (now FSH, 15067-2), «Паратгормон» an intraoperative PTH panel
  (now intact PTH, 2731-8), «Гематокрит» the calculated hematocrit,
  «Лактатдегидрогеназа» LDH in an unspecified specimen, «Фибриноген» a
  fibrinogen "in Blood by calculation" (now the Clauss assay, 3255-7) and
  «Глюкоза (натощак)» plain blood glucose. `resolver_overrides.tsv` gains 72
  Russian rows, each landing where the English name for the test already
  does, except fibrinogen and «Протромбиновое время» (the PT, 5902-2, where
  English "Prothrombin time" answers the INR), and five deliberate
  non-answers: the lipid panel names and the atherogenic index, which has no
  LOINC code. A value in ммоль/л or мг/л picks the molar or mass code as it
  does in English. Bare «СКФ», segmented and band neutrophils, «Протромбин по
  Квику» and «Д-димер» stay unresolved on purpose; the file says why.
  Readings stored under an old answer move with `mirobody recode`. Benchmark
  561 → 638; of 2,968 names checked before and after, only these changed. To
  check: `mirobody resolve "Холестерин ЛПНП" Триглицериды ФСГ Хлор`.

- **The published resolver score is the one the benchmark prints.** The
  three READMEs, `docs/standardization.md` and its Chinese edition,
  `docs/testing.md` and the `standardize-health-data` skill said 347/347,
  while `test_engine_coverage.py` printed 356/356 after #301, 423/423 by
  1.6.2 and 561/561 after this release's resolver fixes (vitamin D, Lp(a),
  urine dipstick, spirometry, the #357 names, fasting insulin and others)
  added their cases: every case added moved the real number and no page
  followed. All seven now say 561, and a new test,
  `test_the_published_score_is_the_case_count`, fails when a page and the
  case count disagree, so a case added without its pages turns the build
  red. How to tell: `pytest mirobody/tests/test_engine_coverage.py -s`
  prints `561/561`, the figure in the README.

- **`resolve_indicator` and `standardize_reading` say why a name has no
  code, as a word and as a sentence.** `mirobody resolve 血脂` printed "a
  category or several tests in one name", but over MCP `resolve_indicator`
  answered only `resolved: false` and `standardize_reading` only `method:
  refused`, so a client could not tell a panel name (ask for one test) from a
  missing spelling (report it). The sentence was also wrong for most
  refusals: every deliberate non-answer in `resolver_overrides.tsv` was one
  `!unresolved`, so `KET` (one urine test), `发烧` (a symptom) and `BMR` (a
  number LOINC has no code for) were each "a category". The 168 rows now say
  which they are (`!category` 50, `!condition` 88, `!ambiguous` 9,
  `!uncoded` 21). Each unresolved name carries `reason_kind` (`category`,
  `condition`, `ambiguous`, `uncoded`, `timing`, `unit_conflict`, `unknown`)
  and `reason`, the sentence the CLI prints; the FHIR coding-decision
  extension carries `reasonKind`. A tie (`TLC`) and a complaint keep their own
  sentence. To check: `resolve_indicator(["血脂", "KET", "发烧", "XYZ指数"])`
  gives `category`, `ambiguous`, `condition` and `unknown`.

- **A name that says when its sample was drawn gets that draw's code, and an
  insulin release test no longer lands in the plain insulin series.** LOINC
  keeps fasting, a meal, a challenge's timed draws and a drug's trough or
  peak in the COMPONENT (`insulin^post CFst`), and the resolver knew a timed
  name only when the whole string was a row: `空腹血糖` resolved through about
  thirty rows, while a user's checkup report showed `空腹胰岛素` with no code.
  Of the 13 fasting analytes the bundle codes, only glucose resolved, and none
  of the five 2-hour post-meal ones. Worse, `胰岛素(60min)`, `(120min)` and
  `(180min)` with mU/L were all coded 20448-7, plain insulin: the bracket
  split off `120min`, which alone answers a glucose draw, the halves became
  "two analytes", and the unit chose insulin, so one release test put three
  values into one series on one day. The draw is now read from the name
  (`lexical.split_timing`: `空腹`, `餐后2小时`, `(120min)`, `2 hour`, `谷浓度`,
  `trough`), the analyte is resolved on its own, and the answer is its sibling
  for that draw (27873-9 for `空腹胰岛素`, 59179-2 in pmol/L; 27826-7 for
  `胰岛素(120min)`; 13037-7 for `空腹C肽`; 74911-9 for `舍曲林谷浓度`). With no
  sibling the name refuses with `reason_kind: timing` and never takes the
  plain code. Of 766 such names generated from the axis table, 734 answer and
  none answers another series (`test_engine_coverage_timing.py`). One answer
  moves: `Insulin 120 min` was 1564-4 (after 75 g glucose, which nothing
  printed) and is now 27826-7, the code every other spelling of that draw
  answers; `recode` moves stored readings. A scale's bare `Body fat` refuses
  and the unit decides, 41982-0 in `%` and 73708-0 in kg, the way `PCT` and
  `TLC` work, and `Waist` answers 8280-0 like `腰围`. Not done, and in
  `docs/roadmap.md`: a clock draw (`Cortisol AM` and `PM` still share
  2143-6), body measurements printed without the measure word (`Hip`,
  `Body Fat %`), and HbA1c in mmol/mol (IFCC), whose code opens a series of
  its own and whose conversion from % is an equation, not a unit factor. On
  the maintained 7,354-case set no answer changes. To check: `mirobody
  resolve "胰岛素(120min)" 空腹C肽` answers 27826-7 and 13037-7.

- **A scan under a watermark text layer is read by OCR** (#317). A PDF
  page dominated by an image stays on its text layer when at least 20 of
  that layer's characters sit on the image (#310): a born-digital report on
  a letterhead background, or a scan already made searchable. A watermark
  laid over a scan as text (`CONFIDENTIAL PATIENT RECORD DO NOT DISTRIBUTE
  OUTSIDE THIS CLINIC`) also clears 20 characters, so the page kept only the
  watermark and the lab table in the image was lost with no warning. The
  text on the image must now also hold a digit, as a report's values and a
  searchable lab scan's layer do; otherwise the page goes to OCR, and the
  watermark is folded back in only where OCR did not read it. A page with no
  digit of its own still stays on its layer when another image page of the
  same PDF passed: a searchable scan's or a letterhead report's last page
  often holds only signatures, and asking each page for a digit sent it to
  OCR for nothing (2 of mirobody-gen's 9 PDF views). To check: the watermark
  page in `test_pdf_scanned_page_ocr_routing.py` is sent to OCR, alone or on
  every page, and the letterhead, searchable-scan and signature pages there
  are not.

- **A urine dipstick's abbreviations are coded under a urine heading, and
  spirometry is the measured value** (#343). Alone, `PRO` answered proline,
  `LEU` leucine, `KET` TP73L gene mutations, `NIT` urea nitrogen, `URO`
  free PSA and `BIL` kidney weight. Under a urine heading (`尿常规`,
  `尿液分析`, `Urinalysis`; not `尿沉渣`) they now code to the codes their
  Chinese names resolve to, so the two spellings are one series, the way
  #329 codes `HR` under an ECG heading; with no heading they refuse
  (`GLU` alone stays a blood glucose). `尿胆红素` resolves to urine
  bilirubin (1977-8). Spirometry names answered the PREDICTED value a
  report prints beside the measured one: `FEV1`, `FEV1/FVC`, `FEV1%` and
  `forced expiratory volume in 1 second` 19925-7 (FEV1/FVC Predicted),
  `FVC` and `forced vital capacity` 19869-7, `DLCO`, `PEF`, `MVV` and
  `时间肺活量` their Predicted codes, so a person's own value joined the
  reference series. Two resolver rules fix the class: a name that is a
  code's whole long name picks that code (`FEV1` is 20150-9's, `thrombin
  time` 3243-3's rather than an interpretation code), and a Predicted pick
  with nothing printed saying predicted moves to its measured sibling (174
  index keys, every one a lung-function code). `%` is admitted for the
  ratio properties, so `FEV1/FVC 78 %` is 19926-5 and `FEV1 % predicted
  85 %` 20152-5, while a bare `FEV1 85 %` still asks. `TG` under a thyroid
  heading (`甲状腺功能`, `甲功五项`, `Thyroid Function`) is thyroglobulin
  (3013-0) and elsewhere stays triglyceride; `TLC` and `TCT` are settled by
  the unit (leukocytes in 10*9/L or total lung capacity in L; a thrombin
  time in seconds), and refuse by name alone. `HPV16` and `HPV18` are the
  genotype DNA codes (77399-4, 77400-0). On the maintained 7,354-case set,
  2 answers go from none to right and 26 from the right analyte to the
  exact code; none moves from right to wrong. To check: `mirobody resolve
  FEV1` answers 20150-9, and a `PRO 阴性` row printed under 尿常规 is coded
  2887-8.

- **About two hundred report spellings stop answering another analyte or
  nothing** (#357). Put through the resolver alone, mirobody-gen's
  model-proposed, judge-checked forms answered 51 of 509 with another
  analyte's code: `BAS#` a mycobacterium culture, `MON#` fibrin monomer,
  `ALC` ethanol, `DIA`/`SYS` inhibin A and a pressure gradient, `GLOB`
  SHBG, `TEMP` oxygen, `BIL-T`/`-D`/`-I` kidney weight, `FAT%` the fat
  mass, `Non-HDL` HDL itself, `LBC` lamellar bodies, `ABO` the reverse
  typing, `Muscle` an mtDNA variant, `CPK` CK-MB, `凝血因子Ⅰ` ionized
  calcium, `hs-cTnI（超敏）` CRP, `前列腺特异抗原` free PSA,
  `游离三碘甲腺原氨酸` and `游离T3*` T3 resin uptake, `红细胞总数` a
  pitted-cell ratio, `血清淀粉酶` a fluid/serum ratio. Each now answers the
  code its usual spelling resolves to, and standard wording that answered
  nothing (体质量指数, 糖链抗原19-9, 补体第三成分, 红细胞沉降速度,
  乙型肝炎病毒表面抗原, N端脑钠肽前体, `FBS`, `tHcy`, the `U-` dipstick
  abbreviations, `血清X` for a serum test) is added the same way
  (`res/loinc/resolver_overrides.tsv`). A flagged name (`游离T3*`) is now
  answered as the bare name before any variant of it reaches the index, and
  a glued half that names two tests is read by the other half:
  `血小板压积(PCT)` is plateletcrit, where it refused. Of the 509 forms,
  10 still answer another analyte, all ones the issue calls arguable
  (25-OH vitamin D2+D3, ApoB) or with no truth code; on the issue's corpus
  check the names resolved go from 58.7% to 64.1% and those coded to
  another analyte from 42 to 21. To check: `mirobody resolve BAS# DIA CPK`
  answers 26444-0, 8462-4 and 2157-6.

- **`code_exec` computes on the rows the model read, under the names it
  read** (#340). Asked to compare lipids over three years and compute
  non-HDL cholesterol and ApoB/ApoA1, deepseek-flash spent up to 22 steps
  and three failed `code_exec` calls. The table it read showed `indicator`
  as the label (高密度脂蛋白胆固醇) while the rows `code_exec` received kept
  LOINC's long name there, so a filter on the name it read matched nothing;
  and `data` was simply the last lookup, which in one run was a keyword
  lookup run beside the lipids that held only HDL, and in another a
  catalogue listing with no readings. Now each row's `indicator` is the
  name the table showed (LOINC's long name, where it differs, is
  `long_name`), a `value` that is a number is one (it arrived as `"1.52"`),
  and `data` is the latest lookup that returned readings joined by earlier
  ones in the turn with the same tool and view, one row per citation rid; a
  catalogue is `data` only when nothing else is. A lookup from another tool
  or view stays in `results`. The tool description, the note on each result,
  the prompt and `docs/python-analysis.md` (and its zh-CN and ja editions)
  say so. To check: `mirobody/tests/test_code_exec_rows.py` replays the
  issue's two runs, including the model's own filter that threw.

- **A file that leaves no reading says so, and a vision model that does not
  read images is named on the upload** (#338). With a local vision model that
  answered a report photo "The image shows a sheet of paper with some printed
  text. I cannot make out the details.", `mirobody doctor --probe` failed the
  vision probe, but the photo was filed 已处理 with 0 readings and
  日期待确认 on the upload day: in 数据 › 文件 it could not be told from a
  file whose readings were stored, and the answer was cached under the
  photo's hash, so the same photo read the same way after the model was
  replaced. A completed file with no reading is now listed `no_readings:
  true` and shown as 未读出指标 (No readings), with the reason when it is
  known (`notice`, in the page's language). An image whose text holds no
  number, the test the vision probe applies, gets the reason "the vision
  model's text for this image holds no number … check the vision model with
  mirobody doctor --probe, then reprocess the file", is not cached by its
  hash, and offers 重新处理 (Reprocess), which reads it again. A file that
  stored nothing drops the date the probe gave it, so nothing asks which
  date it belongs to. A photo with no text at all (a meal) is unaffected.
  To check: point `UTILS_VISION_MODEL` at an endpoint that answers every
  image with prose and upload a report photo; the row reads 未读出指标 with
  that reason, and after the model is fixed 重新处理 stores its readings.

- **A smart-scale screen's fat and muscle charts are no longer filed as body
  weight, and its goal weight is no longer a reading** (#301, the reading
  half; #315 fixed the resolver half). Three screenshots of one app page, the
  体重, 脂肪 and 肌肉 tab each selected by colour and an underline only, went
  through OCR as `体重 | 脂肪 | 肌肉` with nothing marking which tab the chart
  plotted. The extractor then named the chart 体重 after the page title or the
  first tab: with deepseek-flash, the fat and muscle charts' seven points
  joined the body-weight series in 9 of 12 runs (19.8–21.6 kg and 51–52 kg
  beside 74–77 kg, in every stats, trend and chart of body weight), and the
  app's 初始体重 and 目标体重 were stored as readings in 16 of 18. The OCR
  prompt now asks a vision model to write the selected tab, segment or toggle
  as `[selected] label`, and both extraction prompts (the upload's and
  `mirobody parse`'s) name a screen's chart after that tab, its legend or its
  axis title, never the page title, a whole tab bar or a placeholder, and
  leave out goals, targets and starting values. Measured the same way after:
  every tab's seven points under the right code in 12 of 12, no goal or start
  stored, 当前体重, 体脂率 and BMI still read; the four lab reports in
  `demo/upload/` read the same 50 rows. A document-OCR model routed through
  `UTILS_OCR_MODEL` (GLM-OCR) answers only its own task prompts and does not
  mark a selected tab. Still open from #301: coding a screen against the
  device catalogue rather than the lab vocabulary, a card value repeated on
  three screenshots stored three times, and the agent reading a picture
  itself. To check: upload `demo/screens/scale_tab_fat.png`; the Indicators
  page shows seven 脂肪 readings coded 73708-0 and no 目标体重.

- **A medication frequency is read whole or not at all; it no longer comes
  back as a smaller regimen** (#349, #350). The English frequency grammar
  was a list of literal phrases, and a phrase it did not know left a
  fragment it did know: `500 mg 3 times daily` and `1 tablet 2x daily` read
  as once daily (only the spelled-out `three times daily` was listed, so the
  bare `daily` after the digit matched the once row), as did `several times
  daily` and `每天数次`; `three times weekly` and `3x weekly` read as once
  weekly. The weekday pattern matched any word starting with a day's
  abbreviation, so `10 mg once a month` became every Monday (`mon`th),
  `daily, monitor blood pressure` and `daily for 3 months` were refused as
  two frequencies, and `store in fridge`, `sunlight` and `saturated` were
  days. The same shape elsewhere: `Mon-Fri` and `周一至周五` read as the two
  end days; `1 to 2 tablets` and `每次1到2片` as 2; `q24h` came back
  unscheduled; `every 5 hours` and `once a month` kept the dose and dropped
  the frequency; `1 tab t.i.d.` at the end of a sig never matched; and a
  weekly count restated by the days (`twice a week on Mon and Thu`,
  `每周一次，周日服用`) was refused. `parse_dose_instruction` now reads an
  English count and its period as one token (`3 times daily`, `2x/day`,
  `three times per day`, `once a month`), weekdays as whole words with
  ranges expanded (`Sat`, `Sun` and `Wed` count alone only after
  on/every/each), hours as a count per day or a whole number of days
  (`q48h` is every 2 days) in digits, English words or zh numerals up to 99,
  one named time of day as once a day at that time (`at bedtime`, `qhs`,
  `每晚`, `睡前`; a bare noun such as "evening primrose oil" is not one)
  and two different ones as two a day, `weekdays`/`weekends`/`工作日`/`周末`
  as their days, `bd`/`tds`/`qds` and dotted Latin forms, and `8 am`/`8:30
  pm` as clock times. A frequency with no field — a month, a year, a count
  outside 1–4 a day, `N times a week` without the days, hours that do not
  divide a day, a count with no number, a range in words, `Mon or Tue`, a
  step or taper (`daily for 3 days, then twice daily` read as twice daily),
  an exception (`daily except weekends`, `q4h while awake`), a count that
  disagrees with the clock times or the named days — returns `None`. FHIR's structured
  `Timing.repeat` gets the same rule: q24h is once daily, and a range
  (`frequencyMax`/`periodMax`), two doses every 3 days, twice a week with no
  days, a weekday list beside a period or a bare count, or a month now
  leaves the instruction unscheduled instead of reading it as one dose per
  period. A plan already stored keeps its schedule; a sig parsed again
  (a journal sentence, an Apple or FHIR import) gets the new reading. How to
  tell: `meds.parse_dose_instruction("500 mg 3 times daily")[0].slots()` is
  length 3, `meds.parse_dose_instruction("10 mg once a month")` is `None`,
  and `meds.parse_dose_instruction("5 mg daily, monitor blood
  pressure")[0].period_days == 1`. The evidence is
  `mirobody/tests/test_meds_frequency_grammar.py` (904 cases).

- **An Apple device's daily figures had no name and sleep read in `ms`
  (#333).** The aggregator names a day's figures `daily{Method}{Indicator}`
  (`dailyMinOxygenSaturations`, `dailyTotalSleepAnalysis_Asleep(Core)`), and
  none of those names is in the catalogue, so the Indicators page showed the
  storage key with its `.apple_health_export`/`.apple_health` suffix still
  on it, with no label in either language, and a sleep stage or time in bed
  stayed in `ms` for lack of a code. `kernel.metrics.daily_aggregate_metric`
  now reads a generated name back to the catalogue row and method that
  produced it, over the same naming rule the aggregator writes with, so the
  two cannot disagree. A daily figure now always has a label, in `zh` and
  `en` or, lacking an English consumer name, the LOINC long name (the same
  gap an ordinary vital sign already has); a single-method metric's daily
  total (steps, a sleep stage, time in bed) is filed under the source
  metric's own confident LOINC code, so it also reads in the unit that code
  declares (`h`, `min`) instead of the device's storage `ms`; an `avg`/
  `min`/`max` statistic keeps its own identity instead, so three different
  numbers for one day do not collapse into one election winner. The same
  day from an export and from a phone push already shared this identity;
  only the label was missing. To check: import an Apple Health export with
  sleep and oxygen saturation and open 健康指标 (Indicators) -- every row
  reads with a name, and sleep answers in hours, not milliseconds.
- **Lipoprotein(a) printed as `脂蛋白(a)` is Lp(a), not total lipoproteins
  (#332).** No printed spelling reached LOINC's zh-CN key, which has a space
  (`脂蛋白 (a)`), so the bracket split read `a` as an abbreviation and the
  stem answered 2576-7: a person's Lp(a) history was filed and range-checked
  as another analyte, and a reading in nmol/L was refused. `脂蛋白(a)`,
  `脂蛋白（a）`, `脂蛋白(A)`, `血清脂蛋白(a)` and `脂蛋白(a)(Lp(a))` now answer
  10835-7, and 43583-4 in nmol/L. `载脂蛋白(a)` answered apolipoprotein A
  (1883-8) and now answers apolipoprotein(a) (1881-2). `总脂蛋白` and
  `脂蛋白类`, which two alias rows sent to Lp(a), answer total lipoproteins
  and nothing. To check: `mirobody resolve "脂蛋白(a)"` prints 10835-7.
- **Twenty-eight more printed names stop answering an unrelated analyte (#343).**
  `中性粒细胞#`, `淋巴细胞数` and the other absolute counts written with `#`,
  `数` or `计数` answered the percentage codes, so a count joined a series of
  percentages; they now answer the `[#/volume]` codes `绝对值` already used.
  `baPWV (left)` answered thyrotropin, `SBP` sex hormone binding globulin,
  `DBP` vitamin D-binding protein, `ACR` an ankle-brachial pressure ratio,
  `RhD` a fetal cfDNA test, `PAB` para-aminobenzoate, `LIP` a lipoprotein
  subparticle, `总钙` the ionized/total calcium ratio and `部分凝血活酶时间` the
  PT + aPTT panel; each now answers its own test. `酸碱度` (no specimen) and
  `Basal metabolic rate` (as 基础代谢率) now refuse rather than answer
  ionized calcium and a panel. Spirometry, urine dipstick abbreviations
  (`PRO`, `KET`, `BIL`…) and `TG`/`TCT`, which need the report's section to
  answer, are unchanged. To check: `mirobody resolve SBP` prints 8480-6.
- **The docs no longer imply that `SEED_DEMO_DATA=false` removes the public
  demo sign-in (#337).** It stops the demo data and the sign-in page's hint,
  and nothing else: `EMAIL_PREDEFINE_CODES` in `config.yaml` still let anyone
  who reached the app sign in as `you@mirobody.ai` or `mom@mirobody.ai` with
  `111111`, creating the account on first use. The quickstart (en, zh-CN, ja),
  the walkthrough, the skill and SECURITY.md now say so and name the second
  step, `EMAIL_PREDEFINE_CODES={}` in `.env`. The server logs a warning at
  boot when the demo is off and codes are still set, and `deploy.sh` prints
  the same advice. The codes are not switched off with the flag: an account
  someone filled with real reports while trying the demo would become
  unreachable on a deployment with no mail service. To check: run
  `./deploy.sh` with `SEED_DEMO_DATA=false` in `.env`; its last lines say the
  codes still sign in, and with `EMAIL_PREDEFINE_CODES={}` added, `111111` is
  refused.
- **A Chinese, Japanese or Korean member name is stored family name first
  (#339).** 关爱圈 → 添加成员 joined 名 and 姓 given name first with a space,
  so 姓 郑 名 雪 was saved and shown as "雪 郑", and the avatar showed 雪. When
  both parts are Han, kana or Hangul, the name is now written family name
  first with no space (郑雪, 山田太郎); a Latin name stays "John Smith". In
  Chinese and Japanese the form asks for 姓 first. A name saved before keeps
  its old order. To check: add 姓 郑 名 雪; the card reads 郑雪 with the
  avatar 郑. Web client thetahealth/mirobody-web#36.
- **查看 on an Excel file downloads it (#341).** For a file the browser does
  not show in place (`.xlsx`, `.xls`), 查看 and 查看原文件 opened a tab that
  stayed blank, and nothing was saved. Such a file now opens no tab and
  downloads under its own name; PDF, images and text open in the page's
  viewer (#361, below). To check: upload
  `demo/upload/you_lab_results_en_2025-03.xlsx` and click 查看.
  Web client thetahealth/mirobody-web#36.
- **`<br>` in a chat answer is a line break (thetahealth/mirobody-web#35).**
  A table cell is one line, so models break it with `<br>`
  ("2024-06-15<br>仁和市第一医院"), and the answer showed the four characters
  `<br>`. Exactly `<br>`, `<br/>` or `<br />` now renders as a line break, in
  table cells and in text; every other tag is still shown as text, and code
  is untouched. To check: ask for a table whose header puts the date and the
  source on two lines with `<br>`. Web client thetahealth/mirobody-web#37.
- **Uploading and 查看 work on an iPhone (#361).** Three faults in the web
  client, all reported from iOS Safari and Chrome. A photo picked from the
  library could fail to arrive, because the file input was never in the
  page; it now is while the picker is open. After the page was hidden and
  restored from the browser's back-forward cache, the upload socket came
  back but every message was dropped while the upload showed as started;
  the socket now rebuilds itself before it sends. 查看 opened a blank tab
  and filled it once the file had downloaded, so a phone showed a white
  screen for as long as the download took, and on the reporter's phone for
  good. Images, PDFs and text now open in a viewer inside the page: the
  name and a spinner at once, then the file, with links to open it in a
  new tab or save it. On desktop this replaces the new tab. Text files also
  open as UTF-8, so a Chinese `.md` no longer shows `鈥�` for a dash. To
  check: on an iPhone, upload a photo from the library and click 查看; the
  photo opens in the page. Web client thetahealth/mirobody-web#41.
- **One abbreviation printed with its own hyphen no longer answers through
  half of itself (#322).** `HBs-Ag` was split at the hyphen into `HBs` and
  `Ag`, and the half that resolved answered: a hepatitis B surface ANTIGEN
  result was filed as the surface antibody (5193-8). `HBc-Ag` likewise
  answered the core antibody, `Cys-C` an amino-acid screen (15133-2),
  `UMA-CR` serum creatinine, `HCV-Ab` an HCV RNA viral load, and `Anti-TG`
  triglycerides; `NT-proBNP` answered BNP (30934-4), a different assay with
  a different range. The resolver now refuses a hyphen split whose missing
  half names an immunoassay's role (`Ag`, `Ab`, `antigen`, `antibody`) when
  the half that resolved answers a code for the other role, as `HBs` does;
  `HCV-Ag`, `CMV-Ab` and `EBV-Ab`, which answered a viral load, refuse too.
  A tail that agrees (`Thyroglobulin Antibody-Ab`), an `Anti-` prefix
  (`Anti-dsDNA`), a name with its abbreviation, element symbol or method
  (`Ferritin-FER`, `Potassium-K`, `ANA-IFA`) and a bracket (`AFP(XYZ)`)
  answer as before. The spellings reports print got rows of their own:
  `HBs-Ag` 5196-1, `HBe-Ag` 13954-3, `Anti-HBs`/`HBs-Ab` 5193-8,
  `Anti-HBe`/`HBe-Ab` 13953-5, `HBc-Ab` 13952-7, `HCV-Ab` 13955-0, `TPO-Ab`
  8099-4, `Anti-TG` 8098-6, `Cys-C`/`CysC`/`血清胱抑素C` 33863-2, `NT-proBNP` and
  its spaced spellings 33762-6, `UMA-CR`/`UMA/CR`/`mALB/CR` 9318-7. `HBc-Ag`
  stays unresolved: LOINC's core-antigen code is a tissue stain. To check:
  `mirobody resolve "HBs-Ag"` prints 5196-1.
- **Every vitamin D spelling lands in one series (#323).** Most rows answered
  1989-3 (25-hydroxyvitamin D3), but the Russian and Estonian rows and the
  bare English `25-hydroxyvitamin D` answered 62292-8 (D2+D3), and the
  series keeps the analyte, so one person's vitamin D history split in two
  by spelling. Common spellings had no route at all: the `D3` forms
  (`25-羟基维生素D3`), the short `羟` (`25-羟维生素D`), a `血清` prefix,
  `25-OH-D`, `25-OH-D3`, `25-OH-VitD`, `Vitamin D 25-OH`, `Total
  25-hydroxyvitamin D`, `25-羟基维生素D(25-OH-D)`, and Japanese `ビタミンD`.
  All of them now answer 1989-3 in ng/mL and its sibling 14635-7 in nmol/L,
  both in the `calcidiol` series; `维生素D3`, which answered cholecalciferol
  (1990-1, the vitamin itself rather than the 25-OH test a report means),
  joins them. The curated `25羟维生素D`/`25羥維生素D` rows pointed at a phrase
  the index does not hold and now name Calcidiol. `25-hydroxyvitamin D2`
  and `1,25-dihydroxyvitamin D` keep their own codes. To check:
  `mirobody resolve "Витамин D"` prints 1989-3.
- **A journal's `头晕嗜睡` is two coded complaints, and `嗜睡`, `视线发糊`
  and a temple pain code** (#321). The model returned two complaints
  written back to back as one entry in one run and as two in the next, and
  as one entry `头晕嗜睡` could not be coded: the vocabulary is matched
  whole. The journal now writes such an entry as its two complaints when
  the name is CJK only, does not code whole, and exactly one cut leaves two
  halves that each code on the symptom axis (`头晕嗜睡`, `头晕乏力`,
  `头痛头晕`); a half that does not code (`头晕不嗜睡`), three complaints or
  two possible cuts, or two halves with the same code (`头痛太阳穴痛`,
  `头痛头疼`), keep the entry as written. `symptoms_zh.tsv` gains
  `嗜睡`, `犯困` and `困倦` (AS99, where ICPC-3 lists drowsiness and
  excludes it from AS04), `视线模糊`, `视线发糊` and `看东西模糊` (FS05,
  blurred vision) and `太阳穴痛`, `太阳穴疼` and `太阳穴跳痛` (NS01: the
  temple is the side of the head, and NS02 face pain excludes headache).
  An entry written before codes with the new rows after `mirobody recode`;
  a `头晕嗜睡` already written stays one entry, since the split happens when
  a sentence is read.

### Removed

- **The MFA challenge's second copy of the fallback token.** When a passkey
  is required, the sign-in answer carried its fallback (AAL1) token as
  `fallback_token` and again as `access_token`, `token_type`, `expires_in`
  and `refresh_token`, for the retired Flutter client. The web client reads
  only `fallback_token`, so the copies are gone. A client that signed in
  from `access_token` on an `mfa_required` answer reads `fallback_token`.
- **Library code nothing used**, found by searching the repository, its docs
  and examples: `mirobody.units.scan_value_units` (its one caller, the old
  `mirobody/indicator/` package, was deleted); the `SYSTEM_ATC`,
  `SYSTEM_SNOMED` and `SYSTEM_NDC` constants in `kernel.meds` (concepts
  compare RxNorm codes only); `Counts.correlations` in the Apple export
  decoder, counted and never reported; the Garmin decoder's
  unused `Field` alias; and the MCP server's unused
  `CODE_UNSUPPORTED_PROTOCOL_VERSION`.
- **Two documents that had stopped being maintained:** the Chinese edition
  of `benchmarks/intent/README.md`, behind the English one and the only
  non-English page under `benchmarks/`, and `docs/superpowers/plans/`,
  working plans for past releases. Git history keeps both.

## 1.6.2

### Upgrade notes

- **No schema change; run one command afterwards.** Upgrade a Docker install
  with `git pull` and `./deploy.sh`, with the same `COMPOSE_PROFILES` it was
  started with; it pulls `thetahealth4mirobody/mirobody:1.6.2`. The
  vocabulary now answers some names differently: a check-up's pulse, waist
  and Japanese height, a body-composition scale's own words, a name glued to
  its abbreviation, a glucose name with a fasting or tolerance-test label.
  Readings stored before keep their old code (or none) until `docker compose
  exec mirobody mirobody recode` moves them; every change it makes is kept
  in the code history.
- **Some readings change only when their file is read again.** A number
  printed with a thousands comma (`250,000`), a blood-pressure pair the model
  returned as one row, and a scanned PDF page with a printed header or footer
  are read correctly from now on. A file read before keeps what was stored
  until you choose 重新处理 on its row in 数据 › 文件
  (`POST /api/v1/data/reprocess-file`), which erases that file's readings and
  reads it again from the stored file.
- **High and low are judged when a reading is shown.** Nothing stored is
  rewritten, but a value inside its own printed range that the extraction
  model had marked `high` stops being flagged as soon as the new image runs,
  and the records export (CSV and JSON) gains a `flag` column.
- **A stack with `PRODUCTION: true` starts.** On 1.6.1 it restarted in a loop
  even with every secret set in `.env` (#299). An existing install keeps the
  `DATABASE_DECRYPTION_KEY` it has been using: `deploy.sh` generates one only
  for a fresh database, because stored device credentials are encrypted with
  the current key. SECURITY.md says how to replace it.

### Added

- **A physical or dental examination can be stored as a finding.** The file
  extraction has a sixth `detection_method`, `Examination`, and a row with it
  is stored with `kind='finding'`, so `牙周` and `义齿` no longer depend on the
  model calling them Imaging. An `Examination` row whose value is a number,
  alone or with its unit printed inside it (`身高 170cm`, `72次/分`, `97%`,
  `>=97%`; read by `standardize.parse_value` and `normalize_unit`, not a
  narrower regex), stays a measurement and keeps its value and unit; `眼压
  15/16 mmHg` and `结石 3 mm` stay findings. The prompt states the
  Physiological/Examination split as text, not only in the schema's
  description, so a local model sent `json_schema` without seeing that text
  (MiniCPM5-2B labelled all six vitals of an outpatient note `Examination`,
  4 of 4 runs) keeps a measured vital `Physiological`, and asks for a
  split blood pressure's halves to be named for themselves (#281, #284).

- **`view="hour"` says when its minimum and maximum happened.** An hour
  bucket carried only the hour's min/max value, not the clock time, so
  "what was my lowest heart rate between 2 and 5am, and when" had no answer
  short of `view="minute"`, which `BUCKET_CAP` may already have cut. Hour
  rows now carry `min_at`/`max_at`, the local `HH:MM` the minimum/maximum
  occurred (ties go to the earliest); `minute`/`day`/`week`/`month` rows do
  not, since a minute bucket already is the minute its one value fell in.
  Only readings taken at a moment give them: a day figure (an Apple
  export's daily minimum heart rate, stored at local midnight) and a window
  (a sleep session's minimum, stored at its start) do not, since neither
  time is when the extreme happened, and a bucket whose minimum is such a
  figure names no time for it; with `min_at=00:00` beside a day figure, a
  local model answered that the lowest heart rate fell at midnight. How to
  tell: `query_health_indicators(view="hour", ...)` rows show
  `min_at`/`max_at` beside `min`/`max`; a `minute` call's rows do not.

- **Still screenshots of the app, and an index of every picture in
  `docs/images`.** The directory held recordings and diagrams but no still
  picture of the Chinese interface, so anyone writing an article or a post had
  to cut frames out of a GIF, and nothing said what each file shows. Six
  1600 × 900 screenshots in Simplified Chinese are added (`*-shot.zh-CN.png`):
  an answer with its chart and one value's source opened, an indicator after
  `you`'s two 2026 uploads, a question about a shared record,
  `mirobody resolve` in a terminal, the first-run choice between a model key
  and local models, and a journal sentence split into entries. All are taken
  on the synthetic demo accounts. `docs/images/README.md`, with a Chinese
  edition, lists every file in the directory: what it shows, the README line
  it backs and the languages it exists in; the three READMEs link to it.
  English and Japanese stills do not exist yet. To tell:
  `docs/images/README.md` names every file that `ls docs/images` prints.

- **Three synthetic reports in Chinese and in mg/dL, for the walk-through.**
  `demo/upload/` held four files, all in English and, for `you`, all in
  mmol/L, so a reader of Chinese who would rather not upload their own report
  had nothing that shows one test printed three ways. Three more files give
  `you` three earlier years from three places: a hospital lab slip in Chinese
  that prints `LDL-C` in mmol/L (PDF), a photo of a check-up centre's sheet
  that prints `低密度脂蛋白胆固醇` in mg/dL (JPG) and an international clinic's
  export that prints `LDL Cholesterol` in mg/dL (XLSX), sixteen rows each,
  every one invented. The walkthrough and the quickstart (English, Chinese,
  Japanese) point at them. `demo/generate.py` now writes every upload file to
  the same bytes on each run: a workbook used to carry the time it was saved,
  so `mom_clinic_visit_2026-07.xlsx` is saved again with the same cells. How
  to tell: upload the three, open LDL cholesterol under Indicators and it is
  one line, `140 → 128 → 112 mg/dL`, each number opening the file it came
  from; `demo/README.md` has the codes.

- **A general bug-report form.** Startup failures, broken pages and wrong
  answers previously had only a blank issue. "Something does not work"
  now asks for the version, deployment, model and reproduction steps,
  with guidance to use synthetic demo files and remove personal data
  and secrets before filing.

### Changed

- **The READMEs no longer show Theta's user counts.** The English, Chinese
  and Japanese READMEs ended "Numbers you can check" with two live badges
  reading Theta's registered and daily-active users from Theta's public
  stats. Both badges are removed in all three editions; the sentence naming
  Theta as the consumer app this engine runs behind stays, now without
  "with these users today". How to tell: no `README*.md` contains
  `img.shields.io/badge/dynamic`.

### Fixed

- **A number printed with a thousands comma is stored as printed.** A US
  platelet count, `250,000 /uL`, was stored as 250: the value parser read
  every comma as a decimal mark (`12,500` was 12.5, `1,250` was 1.25), while
  the check of a value against the report's text read the same comma as
  thousands, found it printed, and so did not mark the wrong number
  `llm-unverified`. `1,250,000` was not read as a number at all. A comma is
  now read by one rule, `mirobody/units/numerals.py`, which the value parser,
  the reference-range parser and that check all use: several commas, or one
  before a decimal point, group thousands (`1,250,000`, the lakh
  `2,50,000`, `1,250.5`); one comma with exactly three digits after it groups
  thousands (`1,250`, `12,500`); any other comma is a decimal mark (`1,25`,
  `0,125`). The three-digit case is the one both conventions can print: none
  of the 583 such numbers in the repository's benchmarks, demo data, docs
  and tests is a decimal comma (they are counts, and a few lists of two
  readings), and the decimal commas it does print have one or two digits
  after the mark. What it costs is a European value with exactly three decimals,
  such as a specific gravity printed `1,015`, which reads as 1015. Three
  more things follow from the same rule. A reference range printed with
  commas (`150,000-400,000`, `2,15-2,55`) was read as no range and is now
  read. The printed unit of `250,000 /uL` was kept as `,000 /uL` and is now
  `/uL`. And a report printing `1,25` whose value the model wrote as `1.25`
  was marked `llm-unverified` and now is not. The evidence check's own
  thousands pattern is gone; it differed from the rule only where no
  grouping is possible (`0,125`, `1234,567`), which it read as 125 and
  1234567 and now reads as decimals. The answer check
  (`kernel.citations`) must stay stdlib-only and keeps its own copy; it
  agrees on single commas, and `mirobody/tests/test_printed_commas.py` lists
  the shapes where it still differs as strict xfails. Readings already
  stored keep the number they were stored with until their file is read
  again (重新处理 in 数据 › 文件, `POST /api/v1/data/reprocess-file`). To
  tell: `standardize.parse_value("250,000", "/uL").value_num` is `250000.0`
  (it was `250.0`); to list readings stored before the fix, `SELECT
  source_ref, count(*) FROM th_observation WHERE value_text ~
  '(^|[^0-9.,])[1-9][0-9]{0,2}(,[0-9]{3})+([^0-9,.]|$)' GROUP BY source_ref`.

- **A check-up's pulse, waist and Japanese height code.** An outpatient
  note's vitals line or a check-up's physical-exam section prints `脉搏 78
  次/分`; `脉搏` resolved to nothing, so the pulse was stored uncoded, while
  the English `Pulse` already answered 8867-4. `脈搏`, `脉率`, `心跳`,
  `Pulse rate`, `脈拍` and `心拍数` answered nothing too, and so did `腋温`,
  `腰围` and the Japanese `腹囲`. `身長` (Japanese height) and `身长` were
  worse: they answered 94863-8, a transthyretin electrophoresis width. Each
  now resolves through `resolver_overrides.tsv` to Heart rate, Axillary
  temperature, Waist circumference or Body height, and `最高血圧`/`最低血圧`
  and `收缩期血压`/`舒张期血压` to systolic and diastolic blood pressure. On the
  maintainers' resolver set this moves four cases from no answer to the
  right analyte and nothing else. The single letters `P`, `R` and `T` still
  answer nothing: on a lab report `P` is phosphorus. Hip circumference and
  waist-to-hip ratio stay uncoded: the bundled index has no row for them.
  Readings already stored pick up the code with `mirobody recode`. To tell:
  `mirobody resolve 脉搏` prints 8867-4.

- **A blood pressure the model read is stored as two numbers.** A table row
  and a journal entry already split `123/78` into 收缩压/舒张压 (8480-6 and
  8462-4); a pair the model returned was stored as given. Left as one row
  (`血压 120/80`), it was one narrative value with no number in it whatever
  the method: nothing to chart or compare, and a finding once the model
  called the vitals `Examination`. Split into two rows both still named
  `血压`, the two coded to one series that read back as one line
  alternating 120, 80. Both are now split or renamed before they are
  stored, through the table rules' own split (`table_indicators.
  split_pressure`: unit as printed or mmHg, a paired range `90-139/60-89`
  divided between the two), and a Traditional `血壓` and a Japanese `血圧`
  (split into `収縮期血圧`/`拡張期血圧`) are recognised too.
  Readings already stored keep their shape until their file is read again
  (重新处理). To tell: upload a note printing `血压 120/80`; the record
  shows 收缩压 120 mmHg and 舒张压 80 mmHg, not one `120/80`.

- **Examination findings are listed apart from lab analytes.** The backend
  stores an imaging or pathology row as `kind='finding'`, and every
  catalogue row carries that `kind`, but the Indicators panel never read
  it: on a Chinese check-up book, organs whose value is a sentence (心影,
  两肺纹理, 双肾) sat in one list with K, ALT and LDL-C. Findings now get
  their own group after the measured analytes, headed 检查所见 /
  Examination findings, with the sentence in place of a value, unit and
  code. A finding's drawer leads with the sentence and draws no trend chart
  or reference range (thetahealth/mirobody-web#34, for web#31). To tell:
  upload a check-up book with an ultrasound section and its organs are
  listed under 检查所见.

- **A question typed into the Records box is no longer filed as a note
  without a word.** The box on the Data page logs what a person writes, and
  a tester typed a question there (「我最近的血压怎么样？」); it was stored as
  a journal note and never answered, and the only feedback was "kept as a
  note". A question now gets a notice that this box records rather than
  answers, with "Ask in chat", which opens the chat with the text already in
  the input, and "Record it anyway". What counts as a question is a closed,
  tested list: a trailing ？/?, strong Chinese forms such as 怎么样 or 是不是,
  a sentence-final 吗/呢, and an interrogative word at the start of English or
  Japanese. Ordinary log sentences such as 「今天没什么不舒服」 or 「多少有点
  头疼」 do not trigger it (thetahealth/mirobody-web#33). To tell: type a
  question into the Records box and the notice appears instead of a note.

- **A reading's high/low flag is a comparison again, not an extraction
  model's opinion.** A report's printed flag (an arrow, a letter, a copied
  flag column) was stored and read back unchanged, but once any reference
  range was present at all the write side also kept whatever the
  extraction wrote in `status` — its own judgement, not something the
  report printed. Asked which of a check-up's values were out of range, a
  small local model answered with every printed arrow plus an in-range
  glucose its own `status` had called `high`; separately, an OCR run that
  lost a printed arrow left a genuinely out-of-range triglyceride with no
  flag at all, although its value and range both stored cleanly.
  `collect/query.py::_flag_of` now computes `high`/`low` at read time, from
  the stored value against the stored range (the same two columns next to
  it), for the chat tool, the records table, the CSV/JSON export and every
  citation; `flag_text` is read back only where no number can be compared
  (a qualitative result, a finding, an unparseable range), and a printed
  flag the row's own numbers contradict is no longer kept. The write side
  (`indicator_store.value_and_flag`) stops storing `status` for a quantity
  whose range parses to numbers, since the read side now judges it. The
  records export (CSV and JSON) gains a `flag` column it never had. A
  series whose readings carry more than one distinct printed range (a
  different hospital's cutoff) is also now said explicitly: `stats` and
  `trend` carry a `ranges_differ` marker, since an average or a trend's
  elected days can combine readings judged by different reference ranges
  with no range shown at all before this. How to tell: a report with a
  value inside its own printed range, and an extraction that (wrongly)
  marked it `high`, is not flagged in the readings list, the latest value,
  the chat answer or the export; a value whose printed arrow is missing but
  whose value and range both stored is still flagged from the numbers; and
  two readings of one analyte with different printed ranges, the same
  value flagged at one and not the other, show `ranges_differ=true` on a
  `view=stats` or `view=trend` call for that indicator.

- **The documented MCP install command now has a PowerShell form next to
  it.** `claude mcp add mirobody -- uvx --python 3.12 mirobody mcp`, pasted
  into a default PowerShell window, failed with `unknown option '--python'`:
  PowerShell's `.ps1` shim for `claude` consumes the bare `--` before `uvx`
  ever sees it. A tester reported having to switch to `claude.cmd`, CMD or
  Git Bash to get past it. All three READMEs now show the PowerShell form
  (`claude.cmd mcp add ...`) beside the command.

- **A system proxy no longer swallows the internal hosts a trend's own
  containers exempt by default.** `compose.yaml`'s `NO_PROXY` used
  `${NO_PROXY:-default}`, which replaced the whole default list with
  whatever `NO_PROXY` the host (or Docker Desktop, which passes its proxy
  settings into containers) already had set, dropping `llama` from it: a
  tester reported the app container's call to the local model container
  being caught by their system proxy until they added the service name back
  by hand. `pg`, `llama`, `localhost`, `127.0.0.1` and `host.docker.internal`
  are now always exempt for the app and worker containers, with any
  `NO_PROXY`/`no_proxy` the host sets appended rather than substituted. How
  to tell: `docker compose config` with `NO_PROXY=localhost,127.0.0.1` set on
  the host still lists `llama` in both containers' `NO_PROXY`.

- **A trend's percentage now reads as the change from the start.**
  `view=trend` divided the change by the mean of all the readings, not the
  first one, under the field name `delta_pct`, so a reader working the
  arithmetic out by hand got a different number than the one printed: a
  tester reported a model saying "-39.55%" for an LDL series that actually
  fell 33.4% from its first reading. The field is renamed
  `pct_change_from_start` and divides by the first third's mean instead,
  left out (not zero) when that mean is zero; the mean-magnitude divisor
  stays, internal, for the `direction` threshold alone, so a series that
  starts near zero still does not read as a huge move. How to tell: a
  four-point 3.62 → 3.31 → 2.90 → 2.41 mmol/L series reports -33.4%, and no
  trend row anywhere still carries a field named `delta_pct`.

- **A time or frequency word in front of a complaint no longer blocks its
  code.** `standardize_complaint("最近老是头疼")` answered needs-input, and a
  tester reported having to split a journal-style sentence into its bare
  symptom word by hand before the tool would code it. The enumerated
  qualifiers that only say WHEN or HOW OFTEN, never WHETHER (最近, 老是,
  经常, 总是, 一直, 有点, 有些; recently, always, often, "a bit"), are now
  stripped before coding and recorded as evidence on the decision; a
  negation (不头疼, 没有发烧) is never one of them and still abstains exactly
  as before.

- **`query_health_indicators` can read the early hours of a busy day.**
  `start`/`end` took only a whole calendar date, and `view=minute` keeps
  just the newest 92 points per indicator (`BUCKET_CAP`), `view=raw` (the
  DEFAULT) the newest 50 (`ROW_CAP`): a wearable recording about once a
  minute has roughly 1,400 points a day, so most of such a day was
  unreachable in either view, and the cut notice's own advice,
  `end=<the day before>`, skipped the rest of that day instead of reaching
  it. `start`/`end` now also accept a local date-time
  (`YYYY-MM-DDTHH:MM`, inclusive through that minute) when `view` is `raw`,
  `minute` or `hour`; every other view keeps dates only, since day and
  coarser, `stats` and `trend` already answer by calendar day or over the
  whole window regardless of the time named. The cut notice for
  `raw`/`minute`/`hour` now points at one minute before the oldest/first
  point shown instead of the day before (#303). A date-only window also
  used to read a different set of rows than `view=day` for the same date
  whenever a reading's own recorded time zone differed from the person's
  current one (after travel, or an Apple import's default `--tz UTC`);
  every sub-day view now filters by each row's own local day and wall
  clock, the same way `view=day` already does. How to tell: ask for
  `view=raw` (or `view=minute`) on a day with more points than its cap and
  follow the notice's own `end=` suggestion, call after call — every point
  of that day is reached, none repeated, none skipped, instead of jumping
  to the previous day.

- **Device sleep reaches the model in hours and minutes, not milliseconds.**
  Every device decoder stores sleep durations in `ms`, and the read side
  answered a series in the unit its rows carry, so a night's sleep reached
  the model as `24533700 ms`; the default local 2B model read that as 24.5
  hours (#296). A series whose rows were all written by a device in a storage
  unit (`ms`, `s`, `J`) now answers in its LOINC code's own unit when that code
  declares one of the same dimension: 93832-4 sleep duration and 103213-5 time
  in bed in `h`, the sleep stages, latency and wake after onset in `min`,
  energy in `kcal`. Every view, the web chart and the export follow it; the
  device's value and unit stay in `printed`. A unit a report printed is left
  as printed (an ECG's QT in `ms` stays `ms`), and so is a code that declares
  the storage unit itself (HRV SDNN in `ms`, aPTT in `s`). A series with no
  LOINC code at all (Apple's own summed sleep total, its awake and core
  stages among them) still answered in raw `ms` here; the next entry below
  (#297) is its fix. To tell: import a Garmin or Oura sleep export and ask
  `stats` for sleep duration; the row says `unit=h`.

- **The sleep durations with no LOINC code at all now also read in hours
  and minutes, not milliseconds** (#297, following #296/#298 above, which
  fixed only the half of this bug with a CONFIDENT code to read a unit off
  of). `kernel/metrics.py`'s `Metric.canonical` files a name the catalogue
  marks unverified or carries no code for under its own namespace
  (`mirobody-device:<name>`), so `loinc_units` never ran for it and the
  series kept the decoder's raw count forever: Apple's own summed night
  (`sleepAnalysis_Asleep(Total)`, `kernel/decoders/apple.py`'s `ASLEEP_TOTAL`,
  which Apple itself never codes), its awake and core sleep stages
  (`sleepAnalysis_Awake`, `sleepAnalysis_Asleep(Core)`), and Garmin, Oura and
  WHOOP's own `dailyAwakeTime`. A new table,
  `standardize.device_reading_units`, names six such fields by their
  catalogue NAME instead of a code (`sleepAnalysis_Awake`, `dailyAwakeTime`
  and `sleepAnalysis_Asleep(Core)` in `min`, the same unit their own
  unverified or sibling LOINC codes already declare; `sleepAnalysis_Asleep
  (Total)` and the in-bed total `dailyInBedDuration` in `h`; a nap,
  `napDuration`, in `min`), and `collect.query._series_unit` consults it
  whenever a device-only series carries no LOINC at all. Such a reading's
  `value_canonical`/`unit_canonical` are never stored — `standardize.code`'s
  device-namespace branch is untouched, the same as before this fix, so a
  row from before this release and one written today are the identical
  shape — which means the swap has no canonical pair to convert a reading
  through the way the LOINC branch above does. It converts entirely at READ
  time instead: `SeriesUnit` now also carries the series' own storage unit
  and its factor to the chosen one (`stored_factor`), and `_VALUE_STD`
  (and `_ratio`, the same conversion for a single reading) gets one more
  branch, straight off `value_num`, for a row whose `unit_canonical` is
  unset and whose own `unit_ucum` is that storage unit. No `recode`, no
  backfill: existing Apple, Garmin, Oura and WHOOP sleep data reads
  correctly the moment this ships. (An earlier draft of this fix did
  canonicalize the six names at write time instead, until it broke
  `aggregate/election.py`, which prefers a row's `value_canonical` once the
  column is set, on the standing assumption that this namespace never
  carries one: a generated `heartRates` daily average silently became its
  `/s` value, `/min` divided by 60. The read-only design avoids that
  entirely, by needing no write-side change at all.) Everything else
  uncoded keeps its storage unit on purpose: an
  epoch a decoder also writes in `ms` (`sleepEndTime`, `inBedStartTime`,
  `*ReportTimeOffset`) is not a duration, and a genuinely clinical
  millisecond (`hrvRMSSD`, `hrvMin`, `hrvMax`, `qtcInterval*`) is not a
  storage convenience, the same distinction #296 already draws for a
  CONFIDENT code's own `ms`. Per-person unit preferences and a device
  original layer that keeps the vendor's own value and unit beside the
  catalogue one are still open design questions on the parent issue (#297),
  not this fix. To tell: import an Apple Health export with a night's sleep
  and ask `stats` for `sleepAnalysis_Asleep(Total)`; the row says `unit=h`,
  not `unit=ms`.

- **A body-composition device's own words (脂肪, 肌肉, 血氧…) no longer code
  to a lab specimen or an antibody test** (#301, cause 1). A smart scale's
  bare `脂肪`/`Fat` reading in kg coded to 16853-4 `Fat [Mass] in Stool` —
  the only LOINC specimen for a bare "fat" component — and `肌肉` was
  refused, the name alone giving 51763-1, a MuSK antibody titer. `骨骼肌`,
  `基础代谢`/`基础代谢率`/`BMR` and a watch's `压力` stress score reached an
  antibody test, two metabolic PANEL codes and an unrelated obstetric blood
  pressure respectively; none has a LOINC concept the device catalogue
  carries, so all four now abstain instead of answering. `去脂体重`/`瘦体重`
  now abstain too, rather than the lean-body-weight-by-immersion code they
  shared with three other equally-ranked LOINC rows. `血氧`/`SpO2` moved
  from the generic `Oxygen saturation in Blood` to the pulse-oximetry code
  the catalogue's `BLOOD_OXYGEN` ships. Around forty more device names
  (脂肪量, 体水分, 当前体重, 腹围, 安静心率, 指尖血糖, 平均动脉压, and more —
  see `mirobody/res/loinc/resolver_overrides.tsv`) now reach the catalogue's
  own code instead of staying unresolved. Trade-off: a stool panel's bare
  `脂肪` result (阴性/阳性) is now refused rather than coded to stool fat;
  a panel almost always prints `脂肪球`/`脂肪滴` instead, which is untouched.
  A new benchmark, `mirobody/tests/test_engine_coverage_devices.py`, scores
  this vocabulary on its own (89%, seven names an index-level ambiguity
  still blocks), so the lab-report benchmark's own score stays a claim about
  lab reports. How to tell: `mirobody resolve 脂肪` now names
  `Body fat [Mass] Calculated` (73708-0), not a stool test; stored readings
  move to the corrected code with `mirobody recode`.

- **A name run straight into its own abbreviation reaches one rule, for
  every shape a report glues them with** (#305). `白细胞WBC`, `红细胞RBC`
  and the rest of a report's CBC/urinalysis section (no bracket, no space,
  a CJK run straight into Latin) went uncoded while the bracketed
  `白细胞(WBC)` and spaced `白细胞 WBC` forms already resolved: three
  separate code paths, each with its own agreement rule, covered the
  bracket, the hyphen/CamelCase and the space-before-an-acronym shapes, and
  none covered this fourth one. Replaced with one split tried on every
  shape and one agreement rule, by LOINC ANALYTE rather than exact code:
  `BloodGlucose-FPG`, `-OGTT` and `-HbA1c` now behave exactly like their
  Chinese bracket twins `血糖(FPG)`/`(OGTT)`/`(HbA1c)` (see the next entry
  for what those two glucose labels answer now). `乙肝病毒DNA`, `游离T3`,
  `维生素D` and `25羟维生素D` are unchanged.
  A bracketed METHOD or subtype (`血型(Rh)测定`, `乙肝表面抗原(定量)测定`)
  no longer borrows the bare stem's code either: `Rh`/`定量`/`定性` carry
  no code of their own, so the old fallback silently answered through them.
  How to tell: `mirobody resolve 白细胞WBC` now names Leukocytes; stored
  readings move with `mirobody recode`.

- **A day figure no longer shows a midnight clock time.** A device's daily
  figures (Apple's daily minimum heart rate, total sleep, step count) are
  stored at local midnight with `grain='day'`, and the `raw` view (the
  default), `latest` and the records list printed them as `2026-11-18
  00:00:00`, and an hour or minute view labelled its bucket `2026-11-18
  00:00`. Asked when its heart rate was lowest, a local model read either
  as the time. They now show the date alone (`2026-11-18`) in every view;
  readings taken at a moment keep their full time. How to tell:
  `query_health_indicators(indicators=["dailyMinHeartRates"], view="hour")`
  after an Apple import labels each bucket with a date and no clock.

- **A fasting or tolerance-test label on a glucose name is no longer
  dropped.** A name and its own abbreviation are compared by LOINC analyte
  head, so `血糖` (2339-0) and `OGTT` (1518-0, the 2-hour draw of a 75 g
  load) agreed, and the stem answered: `血糖(OGTT)` filed a post-load
  9.5 mmol/L into the plain glucose series, and #305 carried that to
  `Glucose OGTT`, `血糖OGTT` and `葡萄糖OGTT`, which 1.6.1 had refused.
  `血糖(FPG)` lost its fasting state the same way. Now, when only the label
  carries a challenge, the label decides: a timed one (`2h post …`,
  `30m post …`, `3rd specimen …`) is one draw of a series the name does not
  identify, so `血糖(OGTT)` and its other spellings are refused and say
  why; a state (`post cfst`) is the measurement, so `血糖(FPG)`,
  `Glucose FPG` and `BloodGlucose-FPG` answer fasting glucose 1558-6, as
  `空腹血糖` and bare `FPG` already did. `空腹血糖(GLU)` is unchanged. The
  maintainers' resolver set does not move. Stored readings move with
  `mirobody recode`. To tell: `mirobody resolve "血糖(OGTT)"` refuses with
  the reason, and `mirobody resolve "血糖(FPG)"` names 1558-6.

- **A check-up's PSA codes as total PSA again.** `前列腺特异性抗原 0.55
  ng/mL`, the prostate screening test on most Chinese check-ups, was coded
  2857-1 by 1.6.1 and refused by this release before it shipped: the name
  alone answers 15324-7, PSA divided by prostate volume, and the unit used
  to drop that ratio's denominator to reach PSA itself. The METHOD check
  that keeps Thrombin time off aPTT (same component, `coagulation`) was
  also applied to that step, and 15324-7's `Calculated.PLN` matched no
  plain PSA assay. It now applies to siblings of the same component only;
  Thrombin time still answers 3243-3. The names themselves are fixed too:
  `前列腺特异性抗原`, `总前列腺特异性抗原`, `tPSA` and bare `PSA` (which answered
  10886-0, the free fraction) now answer total PSA 2857-1, and `f/tPSA` the
  free/total ratio. On the maintainers' resolver set two cases move, both
  from wrong to right, by name and with a unit; nothing else moves. Stored
  readings move with `mirobody recode`. To tell: `mirobody resolve PSA`
  names 2857-1.

- **`肌酐(Cre)` no longer refuses as two analytes, and a bracketed
  measurement that disagrees with its stem can be settled by the unit**
  (#306). `Cre` (used for creatinine on many Chinese checkup reports,
  alongside `CREA`/`Cr`) also spelled a carbapenem-resistant-
  Enterobacterales culture flag in the shipped index, so the bracket's two
  halves disagreed and the whole name abstained; `Cre` is now a curated
  alias for Creatinine, the same as its `CREA`/`Cr` neighbours, and a
  report's rarer `CRE 阴性`/`阳性` culture flag is still caught by the
  scale gate (creatinine has no qualitative code). Separately: when a
  bracket's two halves name different LOINC codes for the same underlying
  measurement (`血糖(HbA1c)`, `胆固醇(HDL-C)`), `resolve()` refused with
  both codes already named in `rejected_reason`, but a caller with a value
  and a unit had no way to use that. `resolve_reading` now tries the unit
  against both candidates when `resolve()` refuses this way: `血糖(HbA1c)`
  reads as glucose in mmol/L and as HbA1c in %; `胆固醇(HDL-C)` still
  abstains, since both halves fit the same mmol/L unit. Bare `PCT` has the
  same disagreement with no bracket at all — plateletcrit and procalcitonin
  tie at the same rank in the raw index — and is settled the same way: `PCT`
  in % now reads as plateletcrit, `PCT` in ng/mL as procalcitonin. How to
  tell: `mirobody resolve "肌酐(Cre)"` names Creatinine;
  `resolve_reading("血糖(HbA1c)", "5.4", "mmol/L")` names glucose and the
  same term at `"6.1", "%"` names HbA1c.

- **`Glycated albumin`/`Glycosylated albumin` resolve, matching `糖化白蛋白`**
  (reported by a tester). The Chinese name only ever worked because LOINC's
  own Chinese translation for 13873-5 is a direct corpus hit; the alias
  table's own redirect to the English phrase `Glycated albumin` pointed at
  a phrase that was never itself a corpus key, so neither English spelling
  had anything to resolve to. Both now resolve to `Albumin glycated`, the
  two-word order the corpus already carries for this component. How to
  tell: `mirobody resolve "Glycated albumin"` names 13873-5.

- **A hyphen or space between a Latin abbreviation and a CJK or kana run no
  longer breaks a name that resolves fine fused** (reported by a tester).
  `LDLコレステロール` resolved while `LDL-コレステロール` and `LDL コレステロール`
  (a half-width hyphen, or a plain space, between the Latin abbreviation
  and the katakana) did not: the curated alias is keyed on the fused
  spelling, and no existing surface variant produced that spelling back
  from a hyphenated or spaced one. A new surface variant folds a hyphen or
  space at a Latin/CJK or Latin/kana boundary, tried only after the term as
  written has missed, so it can only turn a miss into a hit. `中性脂肪`,
  `HDL-コレステロール`, `γ-GTP`, `25-OH维生素D`, `HbA1c(NGSP)` and `LDL-C`
  are unchanged: none of their hyphens sits at a script boundary, or (`γ`)
  the character on one side is Greek, not Latin. How to tell: `mirobody
  resolve "LDL-コレステロール"` now names 13457-7, the same code as the
  fused spelling.

- **Turkish names with the all-caps İ/I lab reports print now have their
  own vocabulary row** (Discussion #137). `ürik asit` and `açlık kan şekeri`
  had no row at all, in any case; the all-caps forms additionally hit the
  casefold trap `lexical.turkish_i_variants` already works around for
  `GLUKOZ (AÇLIK)` (İ casefolds to `i` plus a combining dot, `I` to `i`
  where Turkish reads `ı`), so once the two rows exist, `ÜRİK ASİT` and
  `AÇLIK KAN ŞEKERİ` reach them the same way `GLUKOZ (AÇLIK)` already
  reaches its own row. How to tell: `mirobody resolve "ÜRİK ASİT"` names
  3084-1 Urate.

- **An Apple Health upload with no records says so.** iOS does not let a
  Shortcut automation read Health data while the phone is locked. The
  automation still uploads, with an empty list, and `POST /apple/health`
  answered it "Apple Health data processed successfully", so a nightly sync
  that read nothing looked like one that worked, on the phone and on the
  server. An empty upload is now answered without processing, with
  `"received": 0` and a message saying the phone must be unlocked; every
  successful answer carries `received`, the number of records the upload
  had. To tell: post `{"healthData": []}` and read the message;
  `docs/apple-health.md` shows both answers.

- **A reference range written with one tilde is no longer struck through.**
  Chinese lab reports print ranges as `7~40`, and an answer quotes them as
  printed. The web client's Markdown renderer kept GFM's default of reading
  any pair of single tildes as strikethrough, so in
  `谷丙转氨酶 11 U/L（7~40）、谷草转氨酶 16 U/L（13~35）` everything between
  the two tildes was struck out and both tildes disappeared, leaving
  `（740）` and `（1335）` on screen; a citation on such a range also landed on
  its two ends as separate values. Only a double tilde (`~~text~~`) strikes
  through now. `frontend/` is rebuilt from thetahealth/mirobody-web `71d5f4a`.
  How to tell: ask about a report that prints two `a~b` ranges in one
  sentence; both read as written, with no line through them.

- **`demo/export.py` lists every seeded panel.** Mom's older panel, seeded
  since 1.6.1, was in her readings and not among the fixture's files, so three
  readings named a file the fixture did not carry, and `demo/test_export.py`
  failed on the reading count. How to tell: `python demo/test_export.py`
  passes, the fixture has three seed files and 2,022 seeded readings, and
  `period` stays at the device coverage (2025-09-15 through 2026-09-14)
  even when a lab panel predates it. The build workflow now runs the export
  tests and lints `demo/`, so a broken fixture no longer passes CI unnoticed.

- **Issue forms use working version and reload commands.** The resolver
  form now prints the package and vocabulary versions through Python;
  the upload form points to `server_version` and uses `docker compose
  up -d` after `.env` changes, because `restart` keeps the old environment.

- **`PRODUCTION: true` no longer refuses to start on a secret `deploy.sh`
  generated.** `Config.placeholder_keys()` scanned `self._raw` — the YAML
  alone — while `get()`/`get_str()` check the environment first; `deploy.sh`
  writes every secret it generates to `.env` and never edits the YAML, so
  `PG_PASSWORD`, `PG_ENCRYPTION_KEY`, `JWT_KEY` and `DATABASE_DECRYPTION_KEY`
  still read as the shipped `REPLACE_THIS_VALUE_IN_PRODUCTION` placeholder to
  the production guard, and every `./deploy.sh` stack with `PRODUCTION: true`
  restarted in a loop (#299). `placeholder_keys()` now shares `get()`'s own
  environment-first lookup, so the real secret in `.env` clears the guard,
  while a placeholder set in the environment itself is still refused.
  `deploy.sh` also now generates `DATABASE_DECRYPTION_KEY` like the other
  secrets on a fresh install. On an existing database it leaves `.env`
  alone instead of writing the placeholder there, unlike `PG_ENCRYPTION_KEY`:
  this key reaches the app only through `env_file`, not compose's own
  variable substitution, so a value `deploy.sh` wrote to `.env` would
  outrank a real key set afterwards in a config overlay for good. Leaving
  it unset keeps `config.devices.yaml`'s placeholder as the effective key —
  the same one already in use — and stored device credentials and OAuth
  tokens keep decrypting. SECURITY.md and the quickstart guides (English,
  Chinese, Japanese) now name `DATABASE_DECRYPTION_KEY` among the secrets to
  set, together with re-encrypting any stored credentials. How to tell:
  with a real value for all four only in `.env` and the YAML still holding
  the placeholder, `Config.placeholder_keys()` is empty and
  `enforce_production_auth_safety()` does not raise; a fresh `./deploy.sh`
  run (no existing database) adds a generated `DATABASE_DECRYPTION_KEY` to
  `.env`, and a run against an existing one leaves it out.

- **A frequency's count — per day, per week, or the length of a period — is
  read correctly instead of falling back to "once"** (#302). `_PER_DAY`,
  `_EVERY_N_DAYS_RE` and `_WEEKLY_RE` each spelled out a handful of literal
  phrases, so a count that was not one of them fell through to the bare
  每天/每日/每周 = once rule and was silently dropped: `每日2次` ("twice a
  day") read as once daily, `每2日1次` ("every 2 days", 日 was not in the
  `每\s*(\d+)\s*天`-only "every N days" pattern) and `每2周1次` ("every 2
  weeks") matched nothing and returned `None`, `隔一日一次` ("every other
  day" spelled out) read as once daily, and `一日3次，一次1片` dropped the
  frequency while keeping the dose — a partial parse the function's own
  docstring forbids. `parse_dose_instruction` now reads prefix (每/一/隔) + an
  optional count + a period (天/日/周/星期, and the English day/week/wk/hour
  spellings) + an optional trailing count + 次/times as one grammar instead
  of a list of phrases, the same shape for days and weeks. `Schedule` has an
  interval and named weekdays, but no "N times a week" field, so `每周2次`
  and `twice weekly` now return `None` rather than read as once weekly, and
  a count the grammar names but has no slot shape for (`每日10次`, `每2天3次`,
  two different counts or periods in one sentence) still refuses rather than
  guessing. How to tell: `meds.parse_dose_instruction("每日2次")[0].slots()`
  is length 2, `meds.parse_dose_instruction("每2日1次")[0].period_days == 2`,
  `meds.parse_dose_instruction("隔一日一次")[0].period_days == 2` (not 1),
  and `meds.parse_dose_instruction("每周2次")` is `None`.

- **A scanned lab page stamped with a printed header and footer now reaches
  OCR.** `extract._pdf_pages` decided a page from its text layer's character
  count alone (`MIN_PAGE_TEXT = 40`), so a checkup centre's header and
  footer, real text on an otherwise scanned page, passed 40 characters on
  their own and the table image behind them was never rendered for OCR: a
  reported 14-page checkup PDF gave 0 readings from its three lab pages,
  58 once they were uploaded as separate images (#304). A page now goes to
  OCR regardless of its character count when its raster images cover at
  least half its area (`SCAN_IMAGE_AREA_FRACTION`, from each image's placed
  bounds) AND fewer than 20 of its own text-layer characters sit on top of
  those images (`MAX_OVERLAID_SCAN_CHARS`, from their char boxes; neither
  check renders anything): a header or footer sits outside the image, in
  the margin, so it never clears that second count, while a letterhead
  background under real report text or a searchable scan's own invisible
  OCR layer does, and stays on its exact text layer rather than paying for
  a re-OCR that could misread a digit the layer already has right. A page
  this rule sends to OCR still gives back its own layer text, unmerged,
  when there is no `ocr` to call or that call fails for it, same as main
  read it before this rule existed; only the scanned table is new to lose.
  Its header or footer text is folded back into a successful OCR call only
  for the lines OCR did not already transcribe off the rendered page
  (`_merge_ocr_text`), so a line is not read twice. How to tell: upload a
  scanned page with a printed header or footer and its rows reach
  Indicators; a report with a background letterhead or an already-searchable
  scan is read without a model call.
  `mirobody/tests/test_pdf_scanned_page_ocr_routing.py` builds all of these
  in-process and asserts the OCR call count on each (skipped without
  `[parse]`, same as `test_extraction_regressions.py` without `[app]`).

- **The `windows-benchmark` CI job no longer fails at random.** It failed in
  five of the last hundred `Test Build` runs, on `main` and on pull requests
  that changed only Markdown, with one of three messages. Two came from the
  test under Windows PowerShell 5.1, `Run-One left a child after probe
  failure.` and `Child survived Stop-Server.`: after `Stop-Server` had killed
  the child and waited for it, the test asked `Get-Process -Id` whether it was
  gone. On .NET Framework that lookup reads the system process list, which on
  a Windows runner still held the child in 9 of 200 tries after the wait had
  returned, for up to 82 ms; PowerShell 7 asks the process itself and never
  did. The test now opens its own handle to the child and asks that handle
  whether the child exited. The third, `Cannot find a process with the process
  identifier` under PowerShell 7, was `Stop-Server` itself: it checked
  `HasExited` and then looked the id up again with `Stop-Process -Id`, so a
  process that exited in between made it throw, and inside `Run-One` that
  error replaced the one that explained the failure. It now kills through the
  handle it already holds, treats a process that is already gone as stopped,
  and still waits for it before returning. How to tell: pull requests stop
  needing a rerun of `windows-benchmark`; on a Windows runner,
  `benchmarks/windows/test-native.ps1` run 40 times in a row under
  `powershell.exe` failed 3 times before this change and none after.

- **The PostgreSQL regression gate no longer deadlocks in teardown.**
  `test_a_cancel_that_lands_while_the_rows_go_in_removes_them` failed
  intermittently in CI with `DeadlockDetected` on the fixture's `DROP SCHEMA
  ... CASCADE`, and passed on a rerun. A file delete erases that file's
  readings in a background task, and the test never awaited it. Teardown
  dropped the schema while that task's transaction was still deleting from
  `th_observation` and `th_extraction`. The fixture now awaits every
  background task the test started, including any those tasks start, before
  it drops the schema. How to tell: looped 200 times against PostgreSQL 17,
  the test failed 65 times before the change; the server logged 103 deadlocks
  and 137 statements against tables already dropped. After the change, 1,000
  runs of the test and 20 runs of the whole file passed, and the server
  logged no errors.

### Removed

- **~40 lines of verified-dead code**, none of it reachable from any route,
  tool, or test, checked by transitive search before removal (no replacement;
  none were used): `TempFileManager.cleanup_temp_file` (the upload temp copy
  was never actually cleaned up through it); `AIClientManager.sync_for_spec`
  (a speculative sync twin for a call site that never arrived; its now-unused
  `OpenAI` import went with it); `PlatformUserService.base_user_service` (a
  property exposing an internal attribute nothing ever read);
  `ValueRangeValidator.is_loaded` (a status property nothing checked);
  `PostgresOverlayStore.for_target` (a generic override lookup duplicating
  what `PostgresMedicationStore.overrides` already does for the one target
  kind in use).

## 1.6.1

### Upgrade notes

- **Nothing to migrate or re-import.** The two schema changes are made at the
  first start: the `th_upload` table that tracks an upload in flight (#279),
  and a default for `tokens_valid_after` that applies to accounts created from
  then on (#282); existing accounts and their sessions are untouched. Every
  other change is in how stored readings are read and named, so a series
  printed in two units, a device metric's name and the journal's names are
  right as soon as the new image runs. Upgrade a Docker install with `git pull` and `./deploy.sh`, with the
  same `COMPOSE_PROFILES` it was started with (`COMPOSE_PROFILES=local-cpu
  ./deploy.sh` for the local stack); it pulls
  `thetahealth4mirobody/mirobody:1.6.1`.
- **A file 1.6.0 listed 已处理 with no readings stays that way** (#275): the
  upgrade does not read it again. Once the setup page shows the model ready,
  choose 重新处理 on its row in 数据 › 文件 (`POST /api/v1/data/reprocess-file`),
  which reads it again from the stored file. Uploading it again works too: the
  text cache keeps only text that was read, and no reading was written. A
  report 1.6.0 read with a scanner's settings among its readings (#235) keeps
  them until it is read again the same way.

### Changed

- **MCP directories have less to get wrong.** Directories that mirror the MCP
  Registry describe the stdio server from its own text. AddonAudit's sandbox
  could not say whether `normalize_unit` and `convert_unit` run offline,
  because their descriptions did not say so; both now do. mcprush gives
  `uvx 'mirobody[agent]' mcp` (about 93 packages) as the install line, and
  `examples/README.md` was the only page pairing that extra with MCP: its row
  for example 04 now says the extra is for the MCP SDK the script loads, and
  that `mirobody mcp` needs only `pip install mirobody`. The READMEs (English,
  Chinese, Japanese) name the registry entry and two directories that list it,
  say to take the install line from the README, and add the community DeepSeek
  Harness plugin to "Build on Mirobody". Glama, which the awesome-mcp-servers
  list requires an entry to pass first, did not index the repository; a
  root `glama.json` now names the maintainer, which is how Glama lets an
  organization's repository claim its listing. How to tell: `tools/list`
  from `mirobody mcp` says "offline" in all three terminology tools.
- **A result that mixes series states each series' constants once** (#269).
  The table the model and an MCP client read hoisted only what was constant
  across the whole result, so a month of glucose and LDL repeated the
  indicator, unit, range, system, code and file on every row; on a paired
  benchmark a repeated, task-irrelevant column cost a 2 B model 10 points.
  Such a result is now one block per series, each with its own
  `(constants: …)` line over a `rid|time|value` table. A series with one row
  stays in a table shared with the others like it, and the blocks are used
  only when shorter than the one table, so a catalogue, stats or latest view
  (one row per series) renders as before: blocking those made them 31% to
  326% longer. Rows are grouped by series, not by name, so two series an
  aggregate row names with a blank indicator stay apart. How to tell: ask
  `query_health_indicators` for raw readings of two indicators over a month
  and each gets its own block, about half the tokens of the one table.
- **`query_health_indicators` names each series once and writes each number
  one way.** A raw row carried three names for one series: LOINC's long name
  (`Cholesterol in LDL [Moles/volume] in Serum or Plasma`), the label
  (`LDL cholesterol, Blood`) and what each report printed (`LDL Cholesterol`,
  `低密度脂蛋白胆固醇`), the last one data that is only the source's. A device
  series had no label and read as its key, `dailyDeepSleepPercentage`.
  Numbers came out unrounded: a converted reading was 5.48 in raw rows and
  5.482994956679169 in a month, and a device export's
  `20.583333333333332` passed through. Now the model reads one name per
  series, the label in the request's language (device metrics included:
  深睡比例, `Daily Deep Sleep Percentage`), or LOINC's long name where there
  is no label or two series in one answer share one; the notes use the same
  name, and asking again by it reaches the same series. Every reading of a
  series carries the series' code, its own in `printed`. The printed name
  moves into `printed` beside the printed value, unit and range; the records
  list and export keep it as `name`. Computed values (min, max, mean, median,
  spread, change, a sum that is not a whole number) have six significant
  figures, as trend's already did, and a reading's float noise is cut to
  the same. The REST rows change the same way; `indicator` is still LOINC's
  long name there, the handle the web's drawer selects by. On a fixture of
  two lab panels and device sleep data, over the per-series blocks above, the
  model's text is 19% shorter for the catalogue, 18% for raw readings, 25%
  for latest, 26% for stats and 45% for months. How
  to tell: `view=raw` over a mixed panel shows `LDL cholesterol, Blood` and no
  `LDL Cholesterol`, and `view=stats` has no number longer than six figures.

### Fixed

- **The journal names a coded reading as the indicator list does.** On a
  Chinese page, a sentence logged in 数据 › 记录 such as
  "昨晚开始头疼，血压150/95" came back as `收缩压 150 mmHg → Systolic blood pressure
  8480-6`: `GET /api/v1/journal` and `POST /api/v1/journal/sentence` sent only
  `display`, LOINC's long name, so the journal stayed English after 1.6.0 named
  the same code 收缩压 in the indicator list (#231). Now a LOINC-coded entry in
  both answers carries `label` from `standardize.label_for` in the request's
  language, the one name `GET /api/v1/health-indicators` gives the same code, and the web client shows it with
  `display` as its tooltip, falling back to `display`; a language switch
  reloads the feed. An English page reads as before: LOINC gives vital signs
  no English consumer name, so they keep `Systolic blood pressure`, and a code
  with one (`Heart rate`) shows it. An ICPC-3 complaint gets no `label` in any
  language and keeps WONCA's English term (头疼 → `Headache NS01`): the bundle
  holds no Chinese ICPC-3 title, and ICPC-3 is CC BY-ND, so writing our own
  would be a derivative we may not publish (`res/icpc3/icpc3.NOTICE`). The web
  side is thetahealth/mirobody-web #27, already in `frontend/`. To tell: with
  `X-Language: zh-CN`, a journal entry coded 8480-6 answers
  `"label": "收缩压"`; with `X-Language: en` it has no `label`.
- **A scanner's settings and a record's history headings are no longer
  readings** (part of #235). Chinese check-up PDFs left `AO%`, `D`, `DR`,
  `FR`, `Frd`, `Frq`, `Gn`, `PAT TIS` and `S/A` in the indicator list. These
  are the settings an ultrasound scanner prints beside its image, and the
  table rules read `FR | 25 | Hz` as a lab row, as the model can.
  `既往史` and `其他` were stored too. Both readers' rows now pass one gate, a
  closed list of labels (`indicator_extractor.NOT_READINGS`) that also holds
  the other admission-record history headings (主诉, 现病史, 个人史, 婚育史,
  月经史, 家族史). The gate tests the label, not its length: `K`, `Na`, `Ca`
  and the ECG's `HR`, `RV5` and `SV1` are still stored. So are an
  echocardiogram's `AO` and `E/A` and `MAP`, which look like scanner
  settings. The vocabulary could not have told them apart, because it
  resolves `K` and `FR` alike, to nothing. Organ rows such as `心影`,
  `两肺纹理` and `双肾` are not affected. They are findings by design (an
  Imaging row is stored with `kind='finding'`), and the web client lists
  them beside lab analytes because it does not read `kind`. That half of
  symptom B is not fixed here (`docs/roadmap.md`). A report read before this
  keeps those rows until it is read again (`POST /api/v1/data/reprocess-file`
  erases its readings first). How to tell: upload a report whose ultrasound
  page prints `Frq`, `Gn` and `FR`. None of them is listed, and its `K` is.
- **An upload made while a local model is still loading says so** (#275).
  On a local stack whose llama.cpp router had not finished downloading the
  text model, a text PDF waited 307 s on its summary, was listed 已处理 with
  no readings and no reason, waited as long again on the readings and then
  failed with "returned an error"; with the OCR model unable to load, a scan
  failed with "InternalServerError". The upload now asks the router first.
  While the model is loading it skips the summary, waits up to two minutes for
  the load, then fails the file with "the local model minicpm5-2b is still
  downloading or loading; upload the file again once the setup page shows it
  ready"; a model the router reports as failed to load is named as such, with
  where to look. Once one upload has waited out the window, the next is told
  at once instead of waiting again. The web file list shows a failed file's
  reason under 处理失败, where it showed only the status. The reason is in
  the language the page is set to: a Chinese page read "图片处理失败: could
  not read the document: ..." with only the first words translated, and a
  reason was written once, in the upload's language. The file row now keeps
  the reason as phrases (`error_phrases`) and the files list says them in
  the language of the request reading it, so switching the page's language
  switches the reasons with it; the web fetches the list again on a switch.
  These reasons, a vision model that read nothing, an empty provider
  response and an upload that was not stored are translated (English,
  Chinese, Japanese, French, Spanish); a missing model key keeps its English
  sentence, since it names configuration keys, and a row written before this
  keeps its text. Each upload message also states the page's language for
  the messages sent while it runs, where the upload socket used the
  browser's. A load the upload
  itself starts (the router reports the model unloaded) still waits for the
  router's own limit; the file reads 处理中 meanwhile (see the next entry).
  How to tell: start the local stack, upload a report before the setup page
  shows the model ready, and the file fails within two minutes with that
  sentence; switch the language in Settings and the sentence follows.
- **A deleted upload stays deleted, and a file says when it is still being
  read** (#241, #240, #239). Deleting an upload still in flight sent only its
  message id; it had no file row yet, so the server answered success with
  nothing deleted, the page dropped the row, and minutes later the upload was
  filed anyway as a second copy of the report with its own extraction. A
  delete during extraction erased the file's readings once, and extraction
  then wrote its own, which outlived the file. And a file was filed 已处理
  before extraction ran, then flipped to 处理失败 with no way to retry. Now
  the upload is recorded while in flight (`th_upload`, keyed by its message
  id) and a delete cancels it: nothing of it is filed and its stored object
  is deleted, the answer says `cancelled`, and a delete that matches neither
  a file nor an upload is a 404. Extraction, and a genotype load, check that
  the file still exists before writing and again after, erasing what they
  wrote if it went in between. A file is filed `processing` until its
  readings are in, then `complete` or `failed`; one still `processing` an
  hour after it last changed, left by a restart, is listed failed with
  "processing stopped before it finished". `POST /api/v1/data/reprocess-file`
  reads a filed document again from its stored object, erasing the readings
  taken from it first, since extraction skips a reading it already has.
  Readings are no longer written for a file whose row was never filed.
  How to tell: start an upload with a slow model, delete the row while it
  says 处理中, and no file appears afterwards; the file list shows a new
  upload as 处理中 until its readings are counted.
- **A series printed in two units is answered in one** (#271). One person's
  total cholesterol, 212 mg/dL from a US lab and 4.90 mmol/L from a Chinese
  one, is one series, and every raw row carried its canonical pair, but each
  view chose its own unit. The web chart plotted the printed numbers and drew a
  fall from 212 to 4.9, its tooltip reading "212 mmol/L · range <200"; a stats
  row answered `min=0.0049, max=0.00548, unit=mol/L, first=212, last=4.90`;
  the trend view used the oldest reading's unit and raw rows each their own,
  and a small model handed both told the person three times that the two
  results could not be compared. Now the read authority picks one unit per
  series, the one this person's reports print most often (the newer on a tie,
  `units.pick_display_unit`, over the whole record so every view and window
  agree), labelled as the reports spell it (`bpm`, where buckets and stats
  said `/min`). A reading in another unit is converted through its canonical
  pair with the factor `units.canonicalize` wrote it with, its range is
  converted with it (`<200` is `<5.17`), and it is named by the code of the
  unit it is now in (14647-2, not the [Mass/volume] 2093-3). Statistics,
  buckets, trends and value bands read that one number. What the report
  printed rides in `printed` for the web's source column and chart tooltip and
  in the export (`printed_value`, `printed_unit`, `printed_ref`); it never
  reaches the model, and neither does `mixed_units`. A reading whose unit does
  not convert (albumin in g/L and umol/L) keeps its unit, is marked
  `unit_differs` and is counted by no statistic, where before the whole
  series had no min, max or mean. Correcting a reading in the drawer edits
  what the report printed, in its unit. `convert_unit(212, "mg/dL",
  "mmol/L")` without a `loinc_code` answered "not interconvertible, report
  the readings separately"; it now says to call again with the reading's code.
  The chart tooltip also escapes the unit and range it reads off a document,
  which it set as HTML. `GET /api/data` still returns each record as written.
  The demo now shows the case: mom's seeded record gained an older US panel in
  mg/dL (`demo/seed/mom_lab_2025-05.md`), as `server/demo.py` had long said it
  had; with every demo file in mmol/L no walk-through ever showed a series in
  two units. How to tell: sign in as `you`, open mom's total cholesterol, and
  the line runs 5.12 to 5.30 mmol/L with "As printed: 198 mg/dL" in the source
  column; `scripts/e2e_docker.sh` checks it (step 2b), and
  `demo/e2e/` holds the issue's two files for an upload run.
- **Statistics, charts and trends name every series.** In
  `query_health_indicators`, the `stats`, `trend` and minute…month views took
  a row's name from the LOINC catalogue alone. A device series and a reading
  that could not be coded have no catalogue name, so their rows came back with
  an empty `indicator`. A device series still showed its own name in `code`.
  A `local:` series has no code either, so nothing in the row said what it
  was: four sleep-stage percentages asked for `view=stats` came back as four
  rows of `%`. 22 of the 29 series in one evaluation database have no
  catalogue name. Those views now fall back to the printed name, as the
  catalogue and the raw readings already did, and stats rows sort by it. How
  to tell: `view=stats` over two device metrics lists both by name, the same
  names the catalogue shows.
- **A reinstalled stack neither locks out its first account nor lets an old
  token into it.** A stack started again on a new database (`docker compose
  down -v`, then `./deploy.sh`) keeps `.env`, and so its signing key, and
  numbers accounts from 1 again. A browser still holding a token from before
  had two outcomes. If it asked before anyone signed up, the server found no
  such account and remembered the id as closed for as long as it ran; the
  next person to sign up got that id, and every token they were given was
  refused: sign-up answered ok and the page went back to the sign-in form,
  with a 401 in the console. If it asked after, the old token opened the new
  account. Found while testing 1.6.1 on a reinstalled local stack. Now a new
  account refuses every token minted before it existed (`tokens_valid_after`
  defaults to its creation, less the minute `iat` allows for clock skew), and
  an id with no account is looked up again on the next request; an account
  closed in Settings is still refused for good. Accounts that already exist
  are unchanged. How to tell: with the old page open, run `docker compose
  down -v` and `./deploy.sh`, then sign up; the data page opens, and the old
  page's token is refused.

## 1.6.0

### Added

- **The docs say how a printed reading becomes a comparable one.** The public
  standardization page (`docs/site/standardization.md`, the site's
  Standardization page) was three bullets and a `resolve("hemoglobin")`
  example, and the reference page opened on vocabulary statistics: nowhere
  said, in order, what happens to `LDL-C 2.48 mmol/L` between the report and a
  trend line, or what a reading that is not coded becomes. The public page now
  walks one test printed three ways (`LDL-C 2.48 mmol/L`,
  `低密度脂蛋白胆固醇 96 mg/dL`, `LDL Cholesterol 101 mg/dL`) through seven
  steps to one series, says where a model takes part and where it does not,
  lists the needs-input and refused outcomes with what a person can do about
  each, and ends with commands to try and the limits. `docs/standardization.md`
  gains the same flow module by module: the source routes, `name_key`,
  `parse_value`, the quality gates, the order of authority in `code()`, the
  resolver's candidate keys, `variant_for_reading`'s four outcomes, every
  reason code, the FHIR Observation `standardize_reading` returns, the series
  key and the canonical value pair, the read side, and confirm and recode.
  Both pages have Chinese editions written for Chinese readers. Every example
  was run against the 1.5.10 bundle. To tell: open the Standardization page;
  its first table is "The steps one reading goes through".
- **The READMEs show how to give the engine to an AI agent.** `mirobody mcp`
  serves the offline tools over stdio, but no README said so: the only MCP
  route they named was the personal link, which
  needs the full app running, so a reader who wanted the engine inside Claude
  Code or Cursor found nothing to paste. Each edition now gives the one line
  (`claude mcp add mirobody -- uvx --python 3.12 mirobody mcp`) under the
  one-command section, a row for it in "Build on Mirobody" beside the
  personal-link row, which now says it needs the running app. On the first
  screen, the two lines under the tagline that listed the sources and then the
  three ways to run it (the link bar and the start table below repeat both)
  are one sentence that says only what the open-source edition adds: the
  record stays on the reader's machine and their agent can query it over MCP.
  One trend across labs and the file behind every number are left to the demo
  and its caption right below, which already show them. A sentence after "What you can do" says Mirobody does not diagnose
  or prescribe and its answers are not medical advice; CPIC is linked where it
  is first named; the footer links Discussions. To tell: run the line,
  then `claude mcp get mirobody` reports it connected.
- **The user guides have Japanese editions.** The README had a Japanese
  edition, but every guide it linked was English and marked （英語）, and
  docs.mirobody.ai had no Japanese pages. The guides the site renders now have
  a Japanese edition beside the English and Chinese ones (`*.ja.md`):
  quickstart, walkthrough, model-choice, local-models, python-analysis and every
  page under `docs/site/`. Each one carries the English ids that other pages
  link to, uses the app's own Japanese labels (「設定 → MCP リンク」), and shows the
  Japanese demo images where they exist. The top-level guides' language line
  names all three editions, and `README.ja.md` links the Japanese guides and the
  site's `/ja/` pages. To tell: open `docs/quickstart.ja.md`; once the site pins
  this release, docs.mirobody.ai/ja/quickstart shows it.
- **Settings makes a personal MCP link for a family member, not only for
  yourself.** `POST /personal/mcp` has taken `{"user_id": …}` for a member
  the care circle lets you read, but the web client posted an empty body, so
  someone who manages a parent could make a link only for their own record
  (#232). Settings → MCP link now has a row for each record: yours, then
  every member on the record switcher's roster, each with its own create,
  regenerate and revoke; a new URL shows once, under the row it reads. A line
  under the hint says one link reads one record and a family member's is
  added as a second MCP server. A member who stopped sharing gets a refusal
  that names them, and their row goes. The web client in `frontend/` is
  rebuilt from thetahealth/mirobody-web `8385563`. How to tell: add a member
  on 关爱圈, create a link on their row in Settings → MCP link; an MCP client
  pointed at it reads that member's record, and Revoke makes it answer 401.

### Fixed

- **An imported Apple Health reading counts on the day its phone showed.**
  `mirobody import apple export.zip --into <id>` said `--tz` was a fallback
  because "Apple records carry their own offset", then read every day in
  `--tz`, `UTC` unless given: an HRV sample written `2026-11-01 07:10:00
  +0800` was filed under 31 October, and a person in China who passed no
  `--tz` had every morning before 08:00 on the day before. The phone push had
  the same shape: a record's `timezone` defaulted to `UTC`, so
  `metaInfo.timezone` (the zone the docs' own example sends) was never read.
  Now a record's day is read in the offset its timestamp carries, unless the
  zone given (`--tz`, else the person's own; for a push, the record's or
  `metaInfo`'s) gives the same offset at that instant, in which case that
  zone is kept, so a daylight-saving day keeps its 23 or 25 hours
  (`decoders.apple.record_zone`, one rule for both front doors). The daily
  aggregation now reads a `UTC+08:00` zone as eight hours east: Postgres
  reads that spelling the POSIX way, eight hours west, and `ZoneInfo` raised
  on it. When a phone's `Asia/Shanghai` and an export's `UTC+08:00` describe
  one day, it is computed once: computed per spelling, every recalculation
  amended each of that day's figures twice. **If you imported before this
  release, run the same import again:** the readings move to their own
  zone (a changed zone now rewrites a stored reading; the value alone used
  to), and the daily figures left on the days they moved off are retracted,
  never deleted (`note_text = recalculated:apple_health_export`). How to
  tell: the re-import prints "Retracted the daily values on N days";
  `SELECT DISTINCT timezone FROM series_data WHERE source =
  'apple_health_export'` names the phone's offset or zone, not `UTC`.
- An older Apple Health export could beat a stream containing later measurements
  for the same day. Generated summaries now choose one valid Apple transport
  by actual sample freshness before coverage, then compete normally with other
  vendors. Push, export and direct-watch totals stay separate and are never
  added together. Reimporting an old export cannot make it fresh by write time;
  missing sample evidence retains the existing ranking. Reproduce with a
  morning export and afternoon push for the same metric and day: the later
  measurements publish their own value (see `docs/apple-health.md`).
- **An Apple re-import keeps its published daily figures when recalculation
  fails.** A person-day or custom derived computation could fail and return
  partial results; the subsequent sweep retracted the figures it had not
  computed and the import reported success. A sweeping recalculation now
  requires every computation to succeed before writing or retracting figures,
  and reports failure to the importer. The incremental worker still isolates
  one person's failure so other records can progress. How to tell: interrupt
  a re-import's aggregation query, then retry; the old daily figures remain
  visible until the retry finishes the timezone repair.
- **Apple imports cover every day across 30-day calculation chunks.** The
  first sample's time of day carried into each next chunk and skipped its
  first day's earlier samples; the sweep could then retract valid summaries.
  Date-range calculations now read complete, consecutive calendar days.
  How to tell: import and re-import 35 days whose first sample is at noon
  and later samples at 01:00; all 35 days retain their daily figures and
  the unchanged re-import writes nothing.
- **A coded reading is named for a person, in the reader's language.** A
  report that printed 低密度脂蛋白胆固醇 was standardized and then listed as
  `Cholesterol in LDL [Moles/volume] in Serum or Plasma` in the indicator
  list, the drawer and the agent's answers, whatever the UI language (#231):
  `th_concept.display_zh` was never written, and LOINC's own Simplified
  Chinese translation (the zh-CN linguistic variant) translates only the six
  Parts of a code, leaving its long name, display name and consumer name
  empty. Every Part the 17,555 codes LOINC ranks as commonly ordered use was
  reviewed against that variant and 1,654 of 9,472 corrected (stale Parts
  from before LOINC restructured the coagulation tests, TSH detection limits
  of 0.01 and 0.001 where the English says 0.05 and 0.005, 贫血小板血浆 for
  乏血小板血浆, Greek letters spelled out, non-standard drug and organism
  names), and those codes gained a Chinese display name and long name
  (`res/loinc/zh_CN_names.tsv`). A first cut then showed the translated long
  name in the drawer, which kept LOINC's syntax (`血红蛋白 [质量/体积]，全血`,
  `心率^静息 [计数型速率]`), and every English reader still read the long name
  itself. Now a coded row carries `label`, the one name a person reads, and a
  catalogue row `facets`, what the code measures axis by axis (specimen,
  property, and timing or method when it has them; a point in time or an
  unspecified specimen is left out), both in the request's language
  (`X-Language` or `Accept-Language`); hemoglobin is 血红蛋白 with 全血 and
  质量浓度, or `Hemoglobin, Blood` with `Blood` and `Mass Concentration`. A
  Chinese `label` is the translated display name; for a code LOINC leaves
  unranked, the display name of a translated code in the same series by the
  same method when they all agree (1,104 codes: the molar fasting glucose a
  report in mmol/L codes to, 14771-0, is 空腹血糖 like its mg/dL sibling), the
  catalogue's label, the Chinese consumer name it shares with a translated
  code (7,544 more codes: `Albumin, Urine` is 白蛋白，尿液), or last its reviewed
  component with any qualifier in brackets (心率（静息）). Any other language
  gets LOINC's English ConsumerName, verbatim, and no `label` where LOINC has
  none (vital signs, whose long names already read plainly). Ten blood-group
  display names kept a caret (`Fy^a 抗原`) and now read `红细胞 Fy(a) 抗原`.
  `indicator` stays LOINC's long name, because callers select by it and two
  series can share one plain name; the agent's tables gain a `label` column,
  and a cite on a number carries `label`, so a device reading or a statistic
  in an answer's sources is named as the list names it. Nothing is stored, so
  a better translation names past readings too. A translation of LOINC belongs
  to Regenstrief under section 12 of the LOINC licence, so these files ship
  under that licence (`res/loinc/zh_CN.NOTICE`) and
  `standardize_build/loinc_names.py --submission` writes the file that goes
  back to them. In the web client (`frontend/`, rebuilt from
  thetahealth/mirobody-web `d83f10b`), the indicator list, All entries and an
  answer's cite sources show `label`; a language switch renames them without
  a reload (the list kept the rows it had fetched, so an English page showed
  Chinese names until a refresh); and the drawer lists the facets one per
  line, closing with the code and LOINC's long name in small type. To tell:
  with `X-Language: zh-CN`, `GET /api/v1/health-indicators` answers a
  hemoglobin row with `"label": "血红蛋白"` and
  `"facets": {"specimen": "全血", "property": "质量浓度"}`; open its drawer on a
  中文 page.
- **A page opened in English asks for English, whatever the browser's
  language.** The web client read `?lang=` once to draw the page and again on
  every request for `X-Language`. Once an in-app link dropped the query, a
  page opened as `/login?lang=en` in a browser set to Chinese stayed English
  but asked the server for Chinese: the indicator list read 体重 and 总胆固醇
  under English headings, and every later request, the chat included, said
  the reader's language was Chinese. A request now asks for the language the
  page is drawn in, which both language switches set (`frontend/`, rebuilt
  from thetahealth/mirobody-web `1047eb1`). How to tell: in a browser set to
  Chinese, open `/login?lang=en`, sign in and open Indicators; the names read
  `Body weight`, `Cholesterol, Blood`.
- **The web client can be read in dark mode.** With the system (or the
  browser, or an embedded view) set to dark, the page painted no background,
  so near-black showed through behind the cream design's near-black text:
  indicator names, tabs and the record switcher disappeared, while headers,
  inputs and cards stayed white. The client now has a dark palette that
  follows `prefers-color-scheme` (the same warm hue, contrast checked: body
  text 12.8:1 or better), paints its own canvas, and reads tokens where about
  110 colours were hard-coded; antd components, the trend and chat charts,
  and the logo switch with it. Light mode looks as it did. `frontend/` is
  rebuilt from thetahealth/mirobody-web `d83f10b`. How to tell: set the
  system to dark and open 指标; names and values read light on a dark page.
- **A long indicator name no longer pushes the newest value off the screen.**
  On Data → 指标 the name column took the width of its longest name: a
  60-character LOINC display, or one unbreakable token such as
  `Cholesterol.in.LDL/Cholesterol.in.HDL…`, took 665px of a 704px table at
  1024px, and 最新值, 记录数 and 最近记录 left the window (#236). Names with
  spaces stayed on one line too, because the records list's stylesheet sets
  `white-space: nowrap` on every table cell. Names now wrap; when the columns
  still do not fit, the table scrolls inside its own frame, and the drawer's
  title wraps the same way. The web client in `frontend/` is rebuilt from
  thetahealth/mirobody-web `985f3c2`. How to tell: at 1024px, open 指标 on a
  record with a long name.

- **查看 on a file no longer leaves a blank tab.** The viewer opens a tab,
  fetches `/files/<key>` with the session's token and points the tab at what
  came back. A request that never finished, or a 200 that was not the file
  (a reverse proxy answering `/files/` with the app's own `index.html` or a
  login page), left the tab on `about:blank` with no message (#238). The
  request now gives up after 60 seconds; a PDF must carry the PDF header, an
  image must come back as an image, and nothing else may come back as HTML.
  Either failure closes the tab and says why, and the second names the
  proxy's rule for `/files/` as the usual cause. How to tell: behind a proxy
  that does not forward `/files/`, 查看 closes the tab with that message.

- **The web client renders again.** The 985f3c2 sync above committed the new
  chunks but not the `index.html` that loads them, so `index.html` still named
  the entry chunk the same sync deleted (`index-mKXkiuxp.js`): the script
  404'd and every page was blank. No release carried it. `index.html` is now
  the one the 985f3c2 build writes; a fresh build matches all 70 files in
  `frontend/assets/` byte for byte and differed only in that script line. A
  new gate, `mirobody/tests/test_frontend_bundle.py`, follows what a browser
  fetches from `index.html` through every chunk it loads and fails on any
  file `frontend/` does not hold. How to tell: `/login?lang=en` renders and
  the network log has no 404; the gate fails on the previous `index.html`
  with `index.html -> assets/index-mKXkiuxp.js`.

- **A checkup name with `测定` or a flag after it codes like the bare name.**
  A Chinese checkup prints the assay word after the analyte,
  `尿酸(UA)测定` and `低密度脂蛋白胆固醇测定`, or a flag mark, `γ-谷氨酰基转移酶*`.
  None of those resolved while the bare name did, so each became an uncoded
  series beside the coded one (#234). After a miss, the resolver now strips a
  trailing `测定` or `*`/`↑`/`↓` and answers as the bare name would, every
  block and the two-analytes rule included: `血脂测定` stays refused and
  `血糖(HbA1c)测定` stays two analytes. `测定` alone, which answered an HbA1c
  device-type code, is refused. Five names from the same reports get override
  rows: `体重指数BMI`, `白球比例`, `中性粒细胞比值`, `红细胞分布宽度-变异系数` and
  `天门冬氨酸/丙氨酸氨基转移酶`; `红细胞分布宽度-标准差` abstains like `RDW-SD`,
  since the 2.83 cut has no reachable code for it. Readings already stored
  under these names move with `mirobody recode`. How to tell:
  `mirobody resolve "尿酸(UA)测定"` answers Urate.

- **Apple HRV (SDNN), walking asymmetry and 20 more device readings show
  up.** A series reaches a day only through the statistics its catalogue row
  declares, and 22 of the series metrics the device decoders write declared
  none, so they were decoded and stored and then shown nowhere: not in the
  indicator list, the dashboard or `query_health_indicators` (#245). Apple
  had eleven of them, among them HRV (SDNN), walking asymmetry and
  double-support time, wrist temperature and six-minute walk distance;
  Garmin, Whoop, Oura and Open Wearables had eleven more, among them recovery
  score, skin temperature, max heart rate and alcohol. Each now declares the
  statistic its own policy names: `avg,min,max` for HRV (SDNN), `total` for
  alcohol, `last` for the rest. WHOOP's profile maximum heart rate
  (`maxHeartRateProfile`) stays stored and unshown: it is the ceiling set in
  the profile, not a measurement (`res/crosswalks/unmappable.tsv`), and a
  daily row would sit beside the measured maximum. A test now fails when a
  decoder writes a series that declares no statistic; sleep stages are
  exempt, since their nightly figures come from the derive rules. Days stored
  before this release are not rebuilt on their own: the aggregator only
  revisits a day whose points are written again. Rerunning
  `mirobody import apple <export.zip> --into <user id>` rebuilds every day the
  export covers and adds no readings. How to tell: after that import,
  `dailyAvgHrvSDNN` has a row per day with HRV, and `query_health_indicators`
  returns it.

- **A reading whose name is only punctuation or invisible characters is
  refused, not filed under no name.** The write path refused an empty name
  after trimming whitespace, but a name such as a lone `：` is not empty, and
  its series key folds to `""` (NFKC makes it `:` and trailing punctuation is
  stripped), so the reading was stored under a blank local series. A lone
  zero-width space (U+200B), byte-order mark or soft hyphen survives that
  fold and prints as nothing, the same blank row on screen. Either is one way
  to get the nameless uric acid row reported from a self-hosted 1.5.10 (#235).
  The gate now requires a character that shows in the folded key every series
  is built from, and such a reading is rejected as `no-name`. A row already
  stored that way stays where it is: changing its report's date moves every
  other reading and leaves that one on its old date, counted neither moved
  nor skipped (the Data page words `skipped` as "already had a reading that
  day"), where the stricter gate would otherwise have failed the whole change
  with "This update could not complete." How to tell: a draft named `：` or
  `"\u200b"` comes back `Rejected("no-name")` from `observations.prepare`.

- **Stale figures and links in the READMEs and docs.** `docs/standardization*.md`
  said 692,577 folded designations (the 1.5.10 bundle's NOTICE says 1,023,273; the figure dates
  from September, before the bundle was rebuilt), the Chinese reference said `骨量` resolves to a dental
  code (it resolves to nothing, as the English said), and both described a
  "downloadable-corpus" semantic index that 1.5.0 deleted. The READMEs said
  MCP serves seven tools; a deployment with a knowledge source also lists the
  two medical-reference tools, and none of them said a personal MCP link
  expires after 10 days. The walkthrough still lettered the stages C · T · A,
  the Chinese README linked the English `python-analysis.md` and called the
  hosted app Theta Wellness without the live user badges the other two
  editions carry, and the docs index had no row for `python-analysis.md` or
  `local-models-roadmap.md`. All corrected in every edition; the READMEs'
  "Numbers you can check" table gains a row for the LOINC cut and its names,
  checked against `fhir_loinc_bundle.NOTICE`. To tell: `grep -c 1,023,273
  README.md docs/standardization.md` prints 1 for each.
- **Four guide errors, and Chinese lines that rendered with stray spaces.**
  `docs/site/file-processing.md` implied `POST /files/upload` files a document
  into the record; it only stores it unless the request sets `file=true`, the
  likely cause of "stored but no readings" that the same section debugs.
  `docs/site/health-data-tools.md` listed the query views without `trend`, which
  the tool schema accepts. The Chinese `model-choice` said two things the
  English does not (that Mirobody never loads weights, that OpenRouter switches
  host after a failure), and the Chinese pipeline page dropped "standardizes
  names and units". The Chinese guides also broke lines mid-sentence, which
  GitHub and the docs site render as a space between two characters; those
  lines are joined. To tell: `grep -n "file=true" docs/site/file-processing.md`.
- **The walkthrough's upload demo shows the list as it reads now.** It ended
  on test names in LOINC's long form (`Cholesterol in HDL [Moles/volume] in
  Serum or Plasma`), the Chinese GIF included. It is re-recorded in English,
  Chinese and, for the Japanese walkthrough, which showed the English one,
  Japanese: the upload, the list by plain names, and total cholesterol's
  drawer with its two readings, specimen, what it measures and its code.
  To tell: `docs/images/upload-demo.ja.gif` exists and `docs/walkthrough.ja.md`
  shows it.

- **Hematocrit printed as `0.45 L/L` and as `45 %` is one series.** `L/L`,
  the SI spelling of a volume fraction, was not a unit the engine knew, so a
  `0.45 L/L` reading was stored with no unit and no canonical value and
  shared no statistic with `45 %` (#202). `L/L` is now a volume fraction: it
  converts to `%` by a factor of 100 and folds to the pair every stored
  percent already has, `(45.0, '%')`. A percent still converts to nothing
  else, because the other dimensionless units hold HbA1c in `mmol/mol`
  (6.5 % NGSP is 48 mmol/mol IFCC, not 65), counts, doses per body mass and
  time per day; and `%` keeps its own canonical pair, which `recode` would
  never rewrite for readings already stored. `红细胞比容` and `红细胞比积`,
  common Chinese names for hematocrit, answered 24360-0, the hemoglobin and
  hematocrit panel: a reading in `%` asked for input and one in `L/L` was
  filed under the panel. Both now code to 4544-3 (one item of #234).
  Readings stored before keep the empty unit they were stored with;
  `mirobody recode` moves the two Chinese names to 4544-3. The resolver
  coverage score is 347/347 and the unit table has 331 units. How to tell:
  `convert_value(0.45, "L/L", "%")` is `45.0`, and
  `convertible("%", "mmol/mol")` is still `False`.

- **A cited id with a comma in it resolves.** `GET /api/citations` took the
  ids as one comma-separated `rids` parameter, but a `ref:doi:` id and a
  document cite such as `/library/lab results, March.pdf#L12-L14` may hold a
  comma: the server cut them into pieces that resolved to `unknown`, and no
  entry came back under the id the client asked about (#192). `POST
  /api/citations` with `{"session_id": …, "rids": [...]}` takes the ids as
  they were cited, with no split and no strip, and the web client in
  `frontend/`, rebuilt from thetahealth/mirobody-web `3b4bcfd`, now asks that
  way. The comma `GET` still answers a web client built before that, and a
  page left open across the upgrade. How to tell: post an id with a comma and
  the answer's `rid` is that id, whole; in the browser, a chip's lookup is a
  `POST /api/citations`.

- **Taking over a managed account and choosing not to share now revokes the
  family member's personal MCP link.** Activation wrote the new owner's
  `health_access` directly and skipped the revocation that lowering the switch
  in the care circle performs, so the link was refused but stayed live: if
  the person later raised the switch again, within the link's 10 days, the old
  URL read their record once more. Unsharing never had that hole, and the docs
  said neither did this. Activation now ends the links the circle no longer
  allows, like every other sharing change (#232). How to tell: after an
  activation that chose "none", the link's row in `th_personal_mcp_url` has
  `revoked_by = 'care_circle'`, and raising the switch leaves it refused.

- **A family member's personal MCP link survives the account it reads being
  merged.** When a person took over a managed account by signing in to one
  they already had, or bound an address that belonged to another account, the
  two accounts were merged but `th_personal_mcp_url` was not: a link someone
  made to read the closed account still named it. It was refused even when
  the person chose to keep sharing, still listed as live to the person who
  made it, and missing from the person's own list of links that read their
  record, where they would revoke it (#232). The merge now moves such a link
  to the surviving account, where every use is checked against the care
  circle as before, so choosing "none" revokes it as it does without a merge.
  Links the closed account made, and the surviving account's links to the
  closed one, are revoked; if one person held links to both records, the one
  that expires later is kept. How to tell: after the merge the link's
  `subject_id` is the surviving account, and revoked rows read
  `revoked_by = 'account_merge'`.

- **A provider that answers nothing is no longer logged as a bug in this
  repo.** The OpenAI client returns `None`, without raising, when an endpoint
  answers HTTP 200 with a JSON `null` body. On 1.5.10 a 587 s `deepseek-utils`
  call did that during the provider's 503 outage, and
  `async_get_structured_output` dereferenced it, so the extraction log read
  `AttributeError: 'NoneType' object has no attribute 'choices'` at
  `utils/llm/utils.py` (found on 1.5.10, #239). Text completion and vision had
  the same unguarded access. Structured output and text completion now return
  their "no model answered" `None`; vision raises `NoResponse`, and an upload
  that fails on it tells the person "… sent back an empty response, which an
  overloaded provider does" instead of a type name. How to tell: the log reads
  `structured output: no response` or `text completion: no response` with the
  model name, and no traceback. The native Anthropic path streams and was not
  affected.

- **A calculation step reads as a calculation.** 1.5.10 named the calculator
  `code_exec`, and the web client, which knew it as `eval` and
  `python_exec`, showed the step as "调用了 code_exec" with a generic tool
  icon. It now reads "完成计算" ("Calculated") with the calculator icon;
  conversations stored before 1.5.10 keep their labels. How to tell: ask a
  question that needs the calculator and open the thinking panel.

- **On a phone the indicator drawer no longer scrolls sideways.** A
  document's readings add a reference-range and a source column, and at
  375px the drawer's table was 492px wide in a 327px column, so the whole
  drawer moved sideways and the source link and the edit and delete buttons
  fell off the screen. Only the table scrolls now, as the indicator list's
  table already did. How to tell: at 375px, open an indicator read from an
  uploaded report.

- **An Apple Health export from an iPhone set to Chinese imports.** Such a
  phone names the export `apple_health_export/导出.xml`, and
  `mirobody import apple` looked only for `export.xml`, so the zip and the
  unpacked folder were both refused ("no export.xml inside the archive"), and
  with `--into` the refusal was a traceback (#244). `export.xml` is still
  tried first; otherwise the export is the `.xml` in the export folder, other
  than `*_cda.xml`, whose root element is `HealthData`, so the lookup no
  longer depends on the phone's language. An archive or folder without one is
  refused in one line, `--into` included. Contributed by Mayuri (#249). How
  to tell: `mirobody import apple export.zip` on a zip holding
  `apple_health_export/导出.xml` lists its readings.

## 1.5.10

### Fixed

- **The agent imports with every langchain the package accepts.**
  `pyproject.toml` asked for `langchain>=1.4.0`, but since 1.5.8
  `agent/middleware/genotype_summarization.py` imports `_summary_config`,
  which langchain added in 1.4.4. deepagents 0.7.23 accepts 1.4.3, so an
  environment that already held 1.4.0 to 1.4.3 kept it on
  `pip install "mirobody[agent]"`, and the agent failed to import
  (`ImportError: cannot import name '_summary_config'`). The floor is now
  1.4.4. How to tell: `pip install "mirobody[agent]" "langchain==1.4.3"`
  refuses to resolve instead of installing an agent that cannot start.

- **A native install encrypts the record with its own key.**
  `scripts/install_native.sh`, which a codespace runs, wrote `JWT_KEY` and
  `CONFIG_ENCRYPTION_KEY` into `.env` but not `PG_ENCRYPTION_KEY`, so from
  1.5.7 chat messages, uploaded files' text and the health profile were
  encrypted under `config.yaml`'s public placeholder. A new install now
  generates one, 32 random bytes in hex as `deploy.sh` makes it. An existing
  install keeps its `.env` and its placeholder: a new key would leave its
  encrypted fields unreadable, and nothing re-encrypts them yet (SECURITY.md,
  `docs/roadmap.md`). How to tell: after a fresh install,
  `grep -c PG_ENCRYPTION_KEY .env` prints 1.

- **A codespace's `.env` is readable by its owner only.**
  `scripts/install_native.sh` set `umask 077` before writing `.env`, but a
  codespace's `/workspaces` carries a default ACL, which takes precedence
  over the umask: `.env` came out 666, and the postgres account could read
  `JWT_KEY` and both encryption keys. The installer now sets 600 after
  writing, as `deploy.sh` does, and `scripts/start_native.sh` narrows an
  existing codespace's `.env` on its next start. How to tell:
  `stat -c %a .env` prints 600.

- **The setup page accepts a working OpenRouter key.** Since 1.5.8 the page
  saved a key only when the chat probe saw the model think, and on the
  probe's short question claude-sonnet-5.5 and gpt-6-luna on OpenRouter spent
  0 reasoning tokens at medium and at high effort; both thought on a question
  that needed it. The page answered "The key did not work: … no native
  thinking was observed" to a key that answered every chat, 6 times out of 6,
  and `mirobody doctor --probe` failed the chat surface the same way. The
  probe now passes on the tool round and reports whether thinking was shown.
  How to tell: an OpenRouter key pasted on the setup page is saved, and
  `mirobody doctor --probe` prints `chat  PASS` with the note.

- **The README counts 902 catalogue members, not 543.** The README in all
  three editions and `docs/standardization` quoted 1.5.9's count. This
  release adds 359 rows and removes none: the 352 laboratory orders the
  unit-family gate admits, the four distances, `altitudes`, `waso` and
  `bloodGlucoseMoles`. How to tell:
  `python -c "from mirobody.kernel import metrics; print(len(metrics.ROWS))"`.

- **The health profile is written from the record by code; the model only
  picks its scenario.** After every ingest `user/profile.py` asked a model to
  rewrite the whole profile: the previous one plus every new reading, every
  value of three years, in up to 32,000 tokens. MiniCPM5-2B on the llama.cpp
  router wrote all 32,000 three times in one 100%-local load, 18 to 21
  minutes each on a GPU. Replayed, it filed readings under headings it made
  up (a urine glucose under 血糖, NEUT% under 电解质), then wrote "无记录"
  lines for panels the person never had and looped on them to the cap. The
  600 s timeout freed the lock while the server kept writing, so the next
  refresh took the router's other slot. Two of the seven profiles it stored
  opened with the prompt's Core Summary instructions, which the agent's
  system prompt carries, and each rewrite read the last, so what one got
  wrong the next kept. None of its scenarios reached the store: every
  profile in that load's database carries the default one.
  Now code writes every section from the record, read through
  `PostgresHealthQuery.records` as the tools and the Data page read it: the
  core summary (sex and age; conditions and the findings the report marked
  abnormal; readings outside their printed range; symptoms reported more than
  once), then each reading with its range and flag, the findings, the
  symptoms and the device week. A refresh renders the past three years (a
  diagnosis however old) and no longer reads the previous profile. The model
  is asked for the scenario alone, one line `场景：<name>` in at most 1,024
  tokens; a name not in the table is not stored, and no answer keeps the
  previous scenario, so the profile is stored without any model. The
  scenario answer has its own 300 s limit, past which the previous scenario
  stays and the record is still stored; a refresh past the 600 s timeout is
  `timed_out`, not `error`, and is not retried. Each note keeps its own line
  and dates: every note is filed in one series, and grouped by series a
  person's notes became one line under the newest note's words.
  `async_get_text_completion` now logs every reply cut at `max_tokens`.
  How to tell: on the same replayed refreshes MiniCPM5-2B answers in 4 to 12
  tokens where it wrote up to 3,266, or 32,000; the lab section quotes each
  reading as stored; the worker logs `profile scenario not picked, previous
  kept` when the model named none.
- **The local evaluation no longer stalls on a large streamed event.**
  `benchmarks/local_models/run.py` read the chat stream one byte at a time,
  and `requests` rebuilds the unfinished line on every read, so a line cost
  time in the square of its length. With a model that reads photos itself, a
  `read_file` result carries the photo as base64, up to 1.5 MB: it took
  minutes to arrive, the question's deadline (checked once per line) never
  fired, and the recorded time was the reader's, not the answer's. The runner
  now reads whatever has arrived (`read1`) and splits the lines itself, so
  each event is still timed when it arrives, chunked stream or not;
  `iter_lines(chunk_size=None)` would have waited for the end of a stream
  that is not chunked. A connection dropped mid-event or a read timeout
  still fails only its question: the reader raises urllib3's errors as
  requests' own, as `iter_lines` did. How to tell: `pytest
  tests/agent/test_local_eval_contract.py -k "large_event or broken_stream"`
  sends a 300 KB event both ways and breaks a stream two ways; the old reader
  was still on the large event after 280 s, and a 1.5 MB event now takes
  0.02 s.
- **Every deployment has a calculator: `code_exec`, in JavaScript for a cloud
  model and in Python for a local one.** A stack started from `compose.yaml`
  alone mounts no Docker socket into the app, yet every chat model was given
  `python_exec` and told to use it, so every call answered "local Python
  execution is unavailable", and a model that then did the arithmetic itself
  could get it wrong and carry the error into the next turn. The calculator is
  now one tool, `code_exec`, with two engines. A model at a cloud service
  writes JavaScript, run in process by QuickJS on WebAssembly (the engine
  under deepagents' `eval` interpreter, new dependency `quickjs-rs`), with no
  container, network or files. A model on this machine or the person's own
  network writes Python in the local container, when a Docker daemon answered
  the one check at startup; without one it writes JavaScript too, and the log
  says why once. Both read the original rows as `data` and `results`, as
  before; the old interpreter's tool bridge, which had models rebuild rows from
  tables, does not come back. The prompt names the language it got. The
  prompt's rule to name a change's direction in words (rise, fall, unchanged)
  sat inside the computation section and now stands with the citing rules.
  `DISALLOWED_TOOLS` still turns it off; `python_exec` and `eval` there are read
  as `code_exec`, with a warning, so an existing setting keeps hiding it.
  `compose.yaml` now says where the Python overlay is; the default deploy is
  unchanged. The web client labels the step by the old names, so a
  `code_exec` step shows as a generic tool until it learns the new one. How
  to tell: on a stack without `compose-python.yaml`, a cloud model's
  calculation question gets a `code_exec` call that returns the result;
  `pytest tests/test_code_tool_capability.py`.

- **"The last N days" reads N days, not N+1.** `query_health_indicators`
  takes `start` and `end` as inclusive local dates, and the model wrote "the
  last N days" as today minus N: asked about the last 60 days, DeepSeek V4.1
  Flash read 61 and answered "61 of the last 61 days" (found by a local
  evaluation). The `start` description, which the chat agent and MCP clients
  both read, now says the window counts both ends and gives a worked
  example: on 2026-03-10 the last 7 days start 2026-03-04, not 2026-03-03. How to tell: ask about "the last 7 days" and
  check that the answer's window starts six days before today; `pytest
  mirobody/tests/test_last_n_days_window.py` holds the example to the window
  the server builds.

- **`query_medications` reads the last 30 days as 30, and says how to count
  a window.** With no dates, `view="log"` promised "the last 30 days" but
  read from today minus 30 to today, 31 days; with only `end`, the window was
  31 days ending there. Both now start 29 days back. The tool's `start`
  description was "inclusive" with no example, the wording that made the
  readings tool read N+1 days; it now quotes the same worked example, from
  one constant (`query.LAST_N_DAYS_EXAMPLE`) both schemas publish. How to
  tell: on 2026-06-10, `query_medications(view="log")` reports the window
  2026-05-12 to 2026-06-10, not 2026-05-11; `pytest
  mirobody/tests/test_last_n_days_window.py` checks the default, the
  `end`-only window and that both schemas carry the example.

- **Citations in an answer are drawn on the values, not as numbered chips,
  and the web client's tables, charts and indicator pages read on a phone.**
  Every cited id was a numbered chip: one sentence carried 19, a table row 7,
  the same row twice in one cell (`114.5 ⁹ ⁹`), and in a narrow cell the chip
  wrapped onto a line of its own; the numbers matched nothing on screen. The
  bundled client (`frontend/`) now underlines the cited values with a dotted
  line and opens all of a group's sources on click, grouped by indicator; a
  shared page draws no marks. Also: a table's label column no longer shrinks
  to one character per line, a line chart's two series are two colours (the
  palette failed four of five checks) drawn straight with each reading
  marked, the Indicators page fits a 375px screen as cards, and its drawer
  charts the readings against the report's range and shows each reading's
  range and flag. The model pill beside a long conversation title no longer
  breaks over two lines. The README and walkthrough demos are re-recorded on
  this client, and the Japanese README shows its own Ask and resolve demos
  instead of the English ones. How to tell: open any cited answer; on a
  phone, open Indicators.

- **A misspelt citation tag no longer reaches the reader, and a value is not
  cited twice.** DeepSeek closed a statement with `<xcite>[r4]</cite>`, which
  every client showed as text, and in English wrote each cite after its
  statement's close (`<statement>…</statement><cite>[r2]</cite>`), which
  `check` reported as a statement with no cite. `kernel.citations.normalize`
  now corrects the first and moves the second inside before the answer is
  kept, and `parse`, `strip` and `check` read the same way. Stray letters
  count as a cite only where ids follow, so `<excite>`, a `<cite>` around a
  journal's title and a chart's JSON are left as written. The automatic cite
  looked only at the character after a value, so `114.5 <cite>[r32]</cite>`
  gained a second `[r32]`; it now also skips a value whose cite follows a
  space, or whose row the claim cites later. The prompt tells the model to
  write a claim once, inside its statement: it wrote one sentence in prose
  and again in a `<statement>` beside it. How to tell: `pytest
  mirobody/tests/test_citations.py mirobody/tests/test_chat_auto_citations.py`.

- **A Chinese question's thinking is Chinese, a Japanese question is
  answered in Japanese, and an English answer has no Chinese words.** The
  web client streams the model's thinking while it works. With DeepSeek V4
  Flash every Chinese and Japanese run thought in English, and a Japanese
  question about cholesterol was answered in Chinese on two runs of four,
  once right after its thinking said "Now answer in Japanese". The note sent
  with a non-English question now asks for the thinking in that language
  too, and the Japanese note and the prompt say kana mark Japanese, not
  Chinese: ten Chinese runs of thirteen then thought in Chinese
  throughout, and nine Japanese runs of nine answered in Japanese (their
  thinking stays English). A prompt rule spelled a change's direction in Chinese
  (`上升/下降/持平`), and English answers copied it ("total cholesterol
  **下降** slightly", four runs of four); it now asks for the words in the
  answer's language, and four English runs had none. How to tell: ask in
  Chinese and watch the thinking; ask in Japanese.

- **The thinking panel's labels stay on one line, and the first-run page
  shows the local models loaded once they are.** A step's label could shrink
  to one character wide beside a long summary ("Loo/ked/up/you/r/heal/th").
  After "use the models on this machine", each model's badge, the size cards
  and the notice kept the lookup made before the save and said "waiting to
  load" beside the page's own "both models have loaded". A one-line source
  read "Lines 13–13". All three are fixed in the bundled client, and the
  README's Ask demos are recorded again on it: the Chinese ones think in
  Chinese, the Japanese one folds DeepSeek's English thinking, and the
  Japanese README gets its own first-run demo (`setup-demo.ja.gif`). How to
  tell: open README.ja.md.

- **A counting question can be asked of `view="stats"`, and its count is
  right.** "How many days last week did I get under an hour of deep sleep"
  is a band plus a count, and the tool returned the whole series; a local 2B
  answered `30.75`, a duration. `query_health_indicators` takes `value_min` /
  `value_max`, and stats rows now carry `days` (distinct local days) and,
  when a band is given, `count_in_range` (readings in it) and
  `days_in_range` (days with at least one). The band is compared on the
  basis the row's min/max/avg use, so it is in the unit the row reports, and
  a series whose readings share no unit gets no count. A series stored in
  pieces (steps as increments, sleep as segments) gets no count either: a
  piece is not a day's value, and three 4,000-step readings counted no day
  above 10,000. A bound that is not a finite number, or a `value_min` above
  `value_max`, is refused; a band on a view that does not count is said, not
  silently dropped. `HealthQuery.stats` takes the band as optional keyword
  arguments, passed only when given. How to tell:
  `pytest mirobody/tests/test_value_range_filter.py`.

- **An empty window says it is empty, not that the record lacks the
  indicator.** When a named window held none of the readings a selection
  matched, `query_health_indicators` fell back to the catalogue under "no
  indicator matched those terms" and added "no data for an indicator means it
  was never recorded". Both are false for a series the record holds outside
  the window, and a local 2B answering PHIA's objective set concluded exactly
  that in 11% of its failures. The tool now reads the selection's
  whole-record statistics before falling back: when it matched, the answer
  is zero rows with "0 readings between <start> and <end>" and each
  indicator's count and first and last dates; only a selection that matches
  nothing falls back. How to tell: `pytest mirobody/tests/test_absence_semantics.py`.

- **Oura's and WHOOP's nightly sleep totals are filed as the night's
  figures.** Deep, light and REM sleep, awake time, latency and the sleeping
  heart and breathing rates are totals over a whole sleep, and the decoders
  filed them under the interval metrics (`sleepAnalysis_*`) or the point
  series (`heartRates`, `respiratoryRates`) with the sleep's start..end. A
  duration union then read every stage as the whole night (90 minutes of deep
  sleep became 480), and Oura's sleeping heart rate became the day's
  average. They now go to the `daily…` summaries, as Garmin's already did, on
  the day the vendor files the night under (Oura's `day`; the day a WHOOP
  sleep ends), and only from the main sleep: an Oura nap, a WHOOP nap, and an
  Oura sleep the user deleted or rejected no longer replace the night. WHOOP's
  cycle average and maximum heart rate go to `dailyHeartRateAvg` and
  `dailyHeartRateMax`. Rows already stored keep their old names and days; a
  re-sync of a night already stored adds the new reading beside the old one.
  The Oura and WHOOP samples in the wheel, which `mirobody.testing.run_samples`
  holds a decoder to, expect this filing and the workout distance below.
  How to tell: `pytest mirobody/tests/test_nightly_sleep_figures.py`.

- **A workout's distance is an exercise distance, and an increment is not a
  daily total.** Oura's `workout.distance` and WHOOP's
  `workout.score.distance_meter` cover any sport and were filed under
  `walkingRunningDistances` (112427-0, walking or running only); both decoders
  and tables now use `exerciseDistances` (55412-1). Fitbit's
  `activities-distance` ("the specified resource's daily total") and Honor's
  daily `DISTANCE` statistic now name `dailyDistance`, unverified because
  Fitbit calculates it from steps and Honor publishes no field or unit for it.
  Health Connect's `DistanceRecord` and Huawei's `distance.delta` stay
  unmapped: each is "distance since the last reading", and `dailyDistance`
  keeps one value a day. The Oura and WHOOP tables are now held to their
  decoders by a test, and say what the decoders file for WHOOP's cycle energy
  (`dailyTotalCalories`), its workout heart rate and Oura's daily sleep score.

- **A nap no longer replaces the night's sleep scores.** WHOOP scores a nap
  under the night's efficiency, performance, consistency and disturbance
  fields, Oura under its `efficiency` and `restless_periods`, and an afternoon
  nap falls in the night's 18:00 day. A night of 91 % and a nap of 80 % read
  80 as the day's last score and 85.5 as `dailyAvgSleepEfficiency`, and the
  night's 12 disturbances plus the nap's one made `dailyTotalSleepDisturbances`
  13. These scores now come from the main sleep only, the rule the nightly
  totals follow (WHOOP `nap` not true; Oura `type` `long_sleep` or absent). A
  nap's score is not filed at all: the catalogue has no nap score, only
  `napDuration`. Rows already stored are not rewritten. How to tell:
  `pytest mirobody/tests/test_nightly_sleep_figures.py -k scores`.

- **A workout's time in a heart-rate zone summarises to that time, not to
  the workout.** WHOOP's zone durations are filed as `workoutDurationLow`,
  `workoutDurationMedium` and `workoutDurationHigh` with the workout's
  start..end, and the catalogue gave those rows a sleep stage's shape
  (`session`/`duration_union`), so `series.aggregate` returned the minutes the
  workout spans: zones of 20, 10 and 1 minutes in a 60 minute workout each
  became 60, and two workouts' 20 and 15 low-zone minutes became 90. The rows
  are now `cumulative`/`sum_delta`, the shape the same workout's
  `activeCalories` and `exerciseDistances` already have, which gives 20, 10, 1
  and 35. `data_type`, `window` and `aggregation_methods` are unchanged, so
  readings land in the same table on the same day; the device bundle carries
  the new shape and `TERMINOLOGY_VERSION` is 1.5.10. How to tell:
  `pytest mirobody/tests/test_workout_zones.py`.

- **Breathing disturbances are no longer filed as awakenings.**
  open-wearables' `sleeping_breathing_disturbances` is Apple's
  `appleSleepingBreathingDisturbances` relayed (open-wearables maps that
  HealthKit type to it, and no other provider sends it), and
  `open_wearables.tsv` filed it under `sleepDisturbances`, 103211-9 Number of
  awakenings, so a night's count of interrupted breathing read as that many
  awakenings in `dailyTotalSleepDisturbances`. Apple counts wrist movements
  tied to interrupted breathing and says they are not an AHI, and `apple.tsv`
  already declined the quantity. The row is now an explicit decline with that
  reason and the decoder quarantines the type; the table maps 48 types and
  declines 45. How to tell:
  `pytest mirobody/tests/test_engine_coverage.py -k open_wearables`.

- **`view="stats"` exposes a median and sample standard deviation to every
  caller.** These statistics were unavailable, and adding them to the SQL row
  alone still left them hidden from the compact output chat and MCP models
  read. Both the row and the model's table now carry `median`
  (`PERCENTILE_CONT(0.5)`) and `stddev` (`STDDEV_SAMP`), using the mean's unit
  guard. Zero remains visible; a single numeric reading has a median but no
  sample standard deviation. Incompatible units yield no invented statistic.

- **A sleep score summarises to the score, not to the night's length.**
  `sleepEfficiency`, `sleepPerformance`, `sleepConsistency` (percent) and
  `sleepDisturbances` (a count) are one figure a vendor computes for one
  sleep, but the catalogue gave them a sleep stage's shape
  (`session`/`duration_union`), so `series.aggregate` ignored the value and
  returned the minutes the sleep spans: WHOOP's 91% efficiency became 480,
  Oura's 93% became 450, and a count with no span became nothing. They are
  now `instant`/`last`, as `sleepQuality` already was: a re-scored sleep
  replaces its earlier score instead of being averaged with it.
  `TERMINOLOGY_VERSION` is 1.5.10. Stored data is untouched: the four stay
  `series` on the 18:00 day, so readings land in the same table on the same
  day, and `dailyAvgSleepEfficiency` and `dailyTotalSleepDisturbances`, which
  read the values all along, are identical before and after on PostgreSQL.
  How to tell:
  `pytest mirobody/tests/test_sleep_scores.py`, which also refuses
  `duration_union` for any metric whose unit is not a time.

- **A crosswalk row that names a code but no indicator now says so.** The
  runtime needs a mapped metric, so a candidate LOINC alone does not establish
  an active mapping. Such rows now carry an explicit unmapped marker without
  claiming the catalogue lacks that code. Honor's elevation remains unmapped
  because its distinct vendor field has not been verified: sharing the
  distance permission scope cannot identify a measurement. Regression tests
  check both the notes and the actual scope lookup.

- **Health Connect activity intensity is filed by level, not by position.**
  The record carries `moderate` and `vigorous` only — there is no light tier —
  and the two rows left the field blank and mapped to light (101688-0) and
  moderate (101689-8). Two blank fields are also one key, so the resolver saw a
  two-row group it could not disambiguate and filed neither. They now name
  `moderate` and `vigorous` against 101689-8 and 101690-6.

- **Vendor crosswalks corrected against the vendors' own documentation.** A
  field-by-field review of Apple, Fitbit, Garmin, Huawei and Samsung (235 rows)
  found seven mappings whose catalogue quantities did not match the fields.
  Molar blood glucose now names `bloodGlucoseMoles` (`15074-8`), while printed
  mass units still select the mass-concentration sibling during coding.
  Huawei's altitude, metres sampled per moment, was mapped to
  "Elevation climbed" and now uses `41905-1` (new `altitudes`); Fitbit's and
  Huawei's awake-at-night duration is WASO and now uses `103215-0` (new `waso`);
  Fitbit's daily step series now targets `dailySteps` (41950-7) instead of the
  unspecified-time indicator; Apple's step *length* (metres) no longer lands in
  the step *duration* (ms) series; and Samsung's apnoea field, an enum of
  detected / not detected, is no longer read as an AHI index.

- **Valid LOINC units no longer exclude queryable laboratory orders.** The
  generator accepted only a small hand-written unit list, dropping orders
  whose declared UCUM unit was already supported by the unit-family table.
  Both sources now validate the code's PROPERTY, admitting 352 additional
  catalogue rows. Their displays, numeric readings, units and six LOINC axes
  are checked against the source manifest.

- **Distance is split the way LOINC splits it.** LOINC names four activities'
  distance separately — 93817-5 Running distance, 93816-7 Swimming distance,
  41953-1 Walking distance, 55412-1 Exercise distance — and the catalogue only
  carried cycling (93818-3) plus a generic \`DISTANCE\` whose code,
  112427-0, is 'Distance walking or running'. A treadmill run therefore landed
  on the walking-or-running indicator and answered "how far did I walk" with
  the running figure. The catalogue carries the four now, so a source that
  knows the activity can file it where LOINC puts it.

- **The alias index keeps the names LOINC actually prints.** The key cap was 50
  characters, carried over from the index this replaced, and it dropped 81 of
  the 287 codes this catalogue carries: their official long names are longer
  ("Lactate dehydrogenase [Enzymatic activity/volume] in Serum or Plasma by
  Lactate to pyruvate reaction" is 112). The cap is now 120, which is above
  every laboratory designation in LOINC 2.83; the classifier-word cap still
  refuses anything that names hundreds of codes. Measured on the catalogue:
  long-name recall 73.9% -> 99.3%, short-name 99.3%, and the names a code
  carried before its current one ("Lactate Dehydrogenase (LDH), Blood") answer
  again — 721 -> 1,128 of 1,159 — so no override rows are needed for them. The
  bundle grows 12.7 -> 17.1 MB.

- **A keyword search reaches every series that shares a name.** `_by_keywords`
  kept one series per printed or display name (`dict.setdefault`), so when a
  lab and a device filed the same analyte under the same name, the second
  series could not be found by keyword: asked for a CGM's fasting glucose on a
  day, the agent answered that there was none, though 1,007 readings were
  stored. A matching name now brings all its series; their rows already carry
  the series, file and modality that tell them apart. On a local deployment of
  `main` with the 20 ESL-Bench synthetic users (lab results and devices seeded
  as structured data), 86 questions comparing a lab value with the same day's
  device value went from 22 to 86 answered correctly.

### Changed

- **The local-model roadmap no longer promises a model in 1.6.0.**
  `docs/local-models-roadmap.md` and its Chinese edition said 1.6.0 would
  ship the two small local models post-trained as Mirobody's own model; no
  release is committed to that. Both editions drop the claim; the training
  plan and its pass bar stay, with no version attached.

## 1.5.9

### Added

- **Queryable chemistry coverage comes from LOINC's Universal Lab Orders.**
  The catalogue now carries 209 additional indicators after reusing the serum
  chemistry rows added alongside them. Every generated row has a recognized
  unit, a distinct internal name, a display that resolves to its code and all
  six axes checked against LOINC 2.83. The combined catalogue covers 226 of the
  1,519 universal orders. A source-axis manifest and synthetic generation tests
  make the coverage and specimen distinctions reproducible.

- **`view="trend"` describes numeric direction and shape from daily source values.**
  Single first/last readings can conceal a hump, dip or repeated swings. The new view
  compares the first and last thirds of observed numeric days and returns their means,
  delta, relative delta, an elapsed-calendar-day slope, direction and shape. Compatible
  multiplicative units are normalized before comparison; unsafe conversions abstain.
  The 2% threshold uses mean absolute magnitude and describes change, not clinical
  significance. Both compact and REST results retain identity, units, source warnings
  and coverage. More than 400 source days returns a partial result with the actual span;
  insufficient, nonnumeric and reported series retain an explicit reason. Citations
  identify the daily contributors, remain distinct from stats and resolve from live data.

- **Answers can cite visible record values without guessing their source.**
  Automatic citations check the metric, recorded unit and any stated encounter
  date, retaining ambiguous claims as `auto_uncited`. Compact tables preserve
  constant columns, escaped cells and aggregate values; chart JSON and existing
  citations stay intact. Repeated reads of one source remain one candidate.
  `AUTO_CITE=off` disables automatic insertion.

- **Unit conversion is a chat tool.** `convert_unit` and `normalize_unit` were
  published to MCP clients only; an answer about a reading recorded in another
  unit needs them before comparing or charting. They are offline, read-only and
  carry no user data, so the chat agent gets them too. `resolve_indicator`
  stays MCP-only.

- **The README has a Japanese edition again.** Japanese readers had English
  and Chinese only: the 1.4.0 `README.ja.md` was archived and then deleted in
  1.5.2, while the engine kept resolving Japanese report terms. `README.ja.md`
  follows the current English page, with its own stage and care-circle
  diagrams (`docs/images/*.ja.svg`), and every edition links the other two.
  Its examples were run against the bundle, which is why the stage table says
  `ヘモグロビンA1c`: `グリコヘモグロビン` does not resolve. The coverage figure is
  now 345/345 in all three editions, the `standardize-health-data` skill,
  `docs/standardization*.md` and `docs/testing.md`; af62f885 and 2725c66e grew
  the suite to 345 cases and every quote kept saying 337. To tell: the
  language line under the README title lists 日本語, and
  `pytest -s mirobody/tests/test_engine_coverage.py` prints 345/345.

### Changed

- **The bundled web client no longer carries the hosted app's consent copy.**
  `frontend/` is rebuilt from thetahealth/mirobody-web `4babe74`, which drops
  19 strings nothing rendered, among them "Your data is securely stored with
  Theta Health" and the CLEAR identity-verification text: a self-hosted
  server's bundle said its data lived with Theta. To tell: `grep -c "Theta
  Health" frontend/assets/*.js` finds nothing.

- **The README, PyPI and Docker Hub open with what Mirobody is, in mirobody.ai's
  words.** They opened with "Turn scattered health data into answers you can
  trace" and "AI health data engine", while mirobody.ai defines Mirobody as
  the record itself: "Mirror Your Body in Data", "One standard, every source,
  one complete picture of you". All three READMEs, the PyPI summary and the
  Docker Hub copy now lead with that definition; tracing every number to its
  source and MCP access follow as what this open-source edition does. To
  tell: the bold line under `# Mirobody` reads "Mirror your body in data."
  (中文「你的健康数字分身。」). The English and Japanese READMEs also name the
  hosted app Theta, as mirobody.ai and thetahealth.ai do, instead of "Theta
  Wellness", and show its registered and daily-active users live from Theta's
  public stats, the same figures mirobody.ai's proof bar reads. The stage
  table now says what each stage is for: Collect and Standardize turn readings
  from scattered sources, genetic files included, into rows of one table, and
  the agent answers by querying that table with tools rather than from the
  model's memory, so every number traces to its file. "Numbers you can check"
  adds the genotype benchmark: five consumer exports and VCF on both reference
  builds decode to the same 13 calls, tested on public 1000 Genomes samples.

- **Stage ② is Standardize (标准化), not Translate (转译).** The stage never
  translates: it keeps the printed name verbatim and assigns a LOINC code, a
  UCUM unit and a local day. The old name collided with real translation, which
  the extraction prompts forbid ("do not translate") and `str.translate` does
  in `zh_fold` and `lexical`, while the README tagline and
  `docs/standardization.md` already called the stage "standardize". Renamed
  with no shim: `mirobody.translate` → `mirobody.standardize` (same modules,
  same exports), `translate_build/` → `standardize_build/`, the skill
  `translate-health-data` → `standardize-health-data`, the import-linter
  contract "standardize has one front door", and the diagrams
  `docs/images/collect-standardize-agent*.svg`. `mirobody.collect` still
  re-exports `StandardIndicator` and `UNIT_CONVERSIONS`, so provider plugins
  need no edit. To tell: `python -c "import mirobody.standardize"` works and
  `import mirobody.translate` raises `ModuleNotFoundError`; a skill installed
  under the old name keeps working until you re-add it as
  `npx skills add thetahealth/mirobody --skill standardize-health-data`.

- **`normalize_unit` is faster, with the same answers.** Every call ran NFKC
  and folded symbols one character at a time, including an input that is
  already a key of the alias table, which is most of what lab reports send.
  An exact alias key now returns before cleaning, ASCII input skips NFKC, and
  the rest folds through one `str.translate` table built from `_SYMBOL_FOLD`.
  To tell: over the 946 bundled alias and canonical spellings one pass takes
  0.15 ms instead of 0.52 ms, and `normalize_unit`, `parse_value_unit` and
  `scan_value_units` match the previous code on 4.5M inputs.

### Fixed

- **The MCP server is published to the MCP Registry, as `ai.thetahealth/mirobody`.**
  `server.json` was written in 1.5.1 but never published, so the official
  registry, and the GitHub and VS Code lists that read it, had no Mirobody
  entry, while third-party directories still showed a retired Theta Health MCP
  whose repository is gone. Each release now publishes the entry after PyPI
  (`.github/workflows/mcp-registry.yml`, signed in by a TXT record on
  thetahealth.ai) and checks that the registry lists the version; every PR runs
  the registry's own validator on `server.json`. The entry's description now
  names what the tools code to: LOINC codes and UCUM units for lab results,
  ICPC-3 for symptoms and diagnoses. 1.5.8 can be published from `main`, since
  its PyPI README already carries the name. To tell:
  `curl https://registry.modelcontextprotocol.io/v0.1/servers?search=mirobody`
  returns the entry.

- **Catalogue generation refuses empty units and preserves specimen siblings.**
  Missing or unrecognized example units previously produced unitless rows;
  an existing serum member also suppressed different-specimen candidates.
  Unit checks now fail closed and collisions are checked after specimen naming.
  Twenty-four-hour results are summaries with no unsupported aggregation task.
  Regenerating the combined catalogue emits zero additional rows.

- **LOINC-derived aliases preserve ambiguity and explicit refusals.** The
  generator counted repeated fields as different code owners, compared names
  before folding and could emit targets requiring a second override hop.
  It now counts distinct codes per folded key and emits only directly reachable
  targets; synthetic release tests cover these cases and empty reruns.

- **Catalogue names retain their measurement identity.** Serum chemistry and
  device names previously missed the catalogue or resolved to another concept.
  Display-name aliases and 18 chemistry rows now bridge that gap; serum sodium
  uses `serumSodium` separately from dietary `sodium`. Instantaneous walking
  speed keeps its device identity because LOINC's code describes a 24-hour
  maximum. Conflicting duplicate catalogue names now fail at load time.

- **Printed unit spellings normalize without guessing between competing units.**
  BMI exponents, cell-count spellings and preparation-prefixed units now
  normalize to UCUM. A field such as `mg/dL, mmol/L` is refused rather than
  silently choosing its last unit. Regression tests pin both the accepted
  spellings and refused conversions.

- **Change citations preserve the metric and explicit sign.** Change/endpoint
  grammar could bypass metric binding, and a stated negative delta could cite
  an increase. Those checks now remain active for every arithmetic role.
  Statistic words are parsed outside the metric name, retaining valid Vitamin D
  and mean corpuscular volume citations. Low-scale trend shapes use a relative
  tolerance, so expressing the same concentration in g/L or ng/L preserves its shape.

- **Automatic aggregate citations retain the claim's identity.** A same-row
  shortcut could cite a glucose average for calcium, the wrong unit or another
  day. Aggregates now pass metric, unit and date/window checks before matching
  fields are combined by citation id. Chinese units use the existing unit
  normalizer, unknown explicit units stay uncited, and citations follow the
  complete unit. Correct named stats and trend values remain citable.

- **A summarized conversation can retain valid citations.** Rids are minted
  for the conversation and subject, and remain valid when messages are folded
  into a summary. The prompt now follows that lifetime; an unminted id or one
  belonging to another person's record is not a source.

- **External answer review now preserves the frozen evaluation contract.**
  `benchmarks/local_models/judge.py` verifies the saved manifest hash and sends
  every typed fact, including duration alternatives, genotypes, ranges and
  tolerances, with current and historical tool evidence. Explicit replacement
  manifests have a recorded identity in `judge-meta.json`. Only completed,
  nonempty answers enter quality grades; missing runs, run failures, unknown
  cases and invalid or contradictory verdicts remain separate in the selected
  denominator and produce a failing exit status. Cache identity covers model,
  endpoint, prompt version, gold and evidence. Recorded and verifiable derived
  values are both supported.

- **A compacted conversation can be read back.** When the history is summarized,
  deepagents writes the messages it dropped to `/conversation_history/…` and names
  the file in the summary; a local model was denied that path, so a long turn that
  was compacted had no way to recover a detail the summary dropped and could end
  with no answer at all. Local models get the path now, and the prompt bounds it:
  at most one page, only when the summary lacks what the question needs.
  `LOCAL_HISTORY_OFFLOAD=off` restores the previous rule.

- **A calculation could fail before it ran: inputs never arrived.** The sandbox
  uploaded `data.json`, `main.py` and `runner.py` through `docker exec` with an
  attached stdin. With some docker SDK/daemon pairs that call returns no exit
  code and the payload is dropped, so every `python_exec` answered "calculation
  inputs could not be transferred" while the tool and the query were fine. The
  files are now written with a base64 body over an ordinary shell command,
  which needs neither an attach socket nor a writable rootfs (`put_archive` is
  refused on this read-only container).

### Added

- **Extra benchmark cases for charts and languages.** The 100-question suite
  asks for a chart twice and is 60% English, so a model that never draws a
  chart, or answers only in English, lost little. `expand_cases.py` builds
  separate cases from the same build and plan: device latest/sum/count, a
  weekly chart, journal counts and absence, in all four locales (journal in
  its own language). Answers use the account's local days and the suite's
  tolerances; the README says how to run them beside the maintained set.

- **Capability probes diagnose record-access failures on source-grounded windows.**
  `benchmarks/local_models/probes.py` reads the generator's flat device records,
  selects disjoint windows with answers separated beyond tolerance, and checks means,
  day counts, maxima, citation traceability and proven absence. The default is at
  most 19 questions per person. Source/account provenance is checked before calls;
  ambiguous source data is omitted with reasons. Full questions and tool evidence
  are saved, while incomplete runs and unattempted questions remain separate from
  answer quality. `--dry-run` inspects the set without account or model calls.
  Explicit units retain their meaning inside parentheses, brackets and quoted
  formatting, so `70 (lb)` cannot pass a `70 kg` gold through an empty unit match.

- **Personal-record evaluation could hide capability gaps behind easy retrieval.**
  `benchmarks/intent` adds 32 source-grounded tasks (24 capability, 8 regression),
  8 patient-disjoint held-out tasks and 4 reliability pairs, using PHIA,
  LifeAgentBench, WearableQA and HealthBench task ideas on fresh synthetic data.
  Conditional/lagged analysis, medication versions and clinician handoffs have
  executable facts; optional external LLM review checks answer evidence and
  reports judge failures separately. Capability and regression scores stay
  separate. Claude Opus 5.5 and GPT-6 Luna now review and calibrate the suite
  with explicit reasoning budgets. Nebula's DeepSeek V4 Pro can independently
  review the same saved answers through an explicit provider and model selection.
  Personal-day joins use Asia/Shanghai; the
  21/7 baseline, full three-result comparisons and task rubrics are aligned.
  Run `python -m benchmarks.intent.run validate`; its READMEs explain
  calibration scope and how actual product answers can be graded. The maintained
  100-question suite and product harness are unchanged.

### Fixed

- **The personal-record judge could borrow a unit from another table column.**
  Adjacent-unit matching now stays within one line and cell; explicit table unit
  columns and adjacent labeled value/unit fields, including two-row key/value
  tables, retain their own binding. The
  evaluator version is bumped so old cached verdicts cannot masquerade as new
  checks. Rejection controls cover cross-column, cross-line and valid layouts.

- **Correct personal-record answers could fail on presentation or safe uncertainty.**
  The two excluded dates are compared without imposing an unrequested listing
  order, while duplicate dates still fail. Medication keys now ask for recorded
  strength and keep it separate from any explicit per-dose instructions; a
  missing instruction cannot be inferred from strength. Earlier medication
  verdicts are invalidated until reviewed against the corrected rubric.

- **The external judge rejected quantities beside dates and units in headings.**
  Chinese commas and commas after ISO dates no longer merge a date or word
  with the next quantity; numeric thousands separators remain supported.
  A plain value column can inherit its enclosing section's unit, while an
  explicit column or row unit takes precedence and a new heading ends the
  binding. Evaluator 9 revalidates saved verdicts without regenerating answers.

- **The 100-question local benchmark failed correct numeric answers.** Sleep
  totals and means were expected in minutes within 0.1, so "47.6 hours" or
  "2858 minutes" for 2858.25 minutes failed, and most device means allowed
  0.1, so 78 mmHg for a 77.67 mean failed. Sleep sums and means whose unit
  the question leaves open are now durations in any unit within 3 minutes,
  and each device value allows half the step it is stated in (1 for steps,
  mmHg and bpm; 0.1 for kg, lb, hours and percent). The suite is now
  `harness100-20261023`, with the same questions and loaded record;
  `tests/agent/test_local_eval_contract.py` pins both cases.

- **The 100-question benchmark failed unit conversions written in the
  plural.** An English label bound only its exact word, so "about 153.7 lbs"
  or "153.66 pounds" never matched the `lb`/`pound` label and a correct
  kilogram-to-pound answer failed. A word label now also binds its plural;
  a swapped or wrong value still fails. Questions and expected facts are
  unchanged, so saved results can be rescored with `score.py`.

- **The 100-question benchmark failed correct answers it could not parse,
  and named files the product never shows.** Absence ("There is no genotype
  file"), "does not establish a normal genotype", coverage ("only 7 of 35
  sites"), a value in a clause or list item after its label, table rows,
  answers from a document's stored readings, short drug names and year-less
  dates were all scored wrong, while a reported value still fails an
  absence fact and a swapped ALT/AST still fails.
  Questions also named corpus files like `p002_2026-04-02_e15a.jpg`, which the
  product's `/library/` renames, so models searched for or refused a missing
  file; they now name the document by type and date. The suite is
  `harness100-20261023b` (same loaded record); each class has a case in
  `tests/agent/test_local_eval_contract.py`.

- **The benchmark's absence phrases passed answers that report a value.**
  "Your insulin was 7.2; no other tests were abnormal", "No your insulin
  result is 7.2" and "There is no other insulin result" all counted as
  stating absence, because any "no … result" matched. A determiner, a
  possessive or "other" after "no" or "any" now rules the phrase out;
  "There is no genotype file" still passes. The suite is
  `harness100-20261023c`; the contract test has these cases.

- **A self-hosted server introduces itself as Mirobody, not Theta.** With
  `EMAIL_FROM_NAME` unset (it is commented out in `config.yaml`), sign-in codes
  went out from "Theta Wellness", and with `WEBAUTHN_RP_NAME` unset the browser
  offered to save a passkey for "Theta Health": the hosted product's names, on
  a server Theta does not run. Both now default to "Mirobody", the sender
  default lives in one place instead of four, and `config.yaml` documents both
  keys. To tell: request a sign-in code without setting `EMAIL_FROM_NAME`; the
  sender reads Mirobody.

## 1.5.8

### Added

- **Local Python analysis setup in English and Chinese.** The guide now
  explains the original-result inputs, container isolation, opt-in Docker
  socket access and executor failure behavior in both languages. Start with
  [the setup guide](docs/python-analysis.md) or its
  [Chinese edition](docs/python-analysis.zh-CN.md).

- **Real progress during long-conversation summarization.** The web client
  previously had no signal while the summary model worked. Actual middleware
  execution now emits content-free `context` start/completion/failure events,
  which the frontend source renders in the thinking panel. Summary contents
  stay internal; committed cutoffs remain separate in `usage.context`.

- **A reproducible 100-question harness regression.** The former 24+6 cases
  covered too few task types and depended on old generator filenames. The
  current suite derives its answers from pinned mirobody-gen sources for
  eight synthetic people: 60 English, 30 Simplified Chinese, five Japanese
  and five Traditional Chinese questions, matching the four frontend locales.
  Tasks include OCR/handwriting, genetics/PGx, medication history and follow-ups.
  A 30-question smoke selection keeps quick checks bounded. Source and case
  hashes, audit outcomes, session dependencies and a fixed evaluation clock
  accompany each run. First visible reasoning counts as first token; first
  reasoning, tool activity, answer and completion are also reported separately.
  Archived scores remain historical, and unpassed source audits remain explicit.
- **A long-context gate that requires two automatic summaries.** One scored
  follow-up uses distinct source-backed device batches to grow the same real
  conversation, within a 16-request pressure budget. It requires two advancing
  DeepAgents summary events and completed summary-model calls before checking
  the earlier comparison label, dates and values. Pressure cost is retained;
  unexercised contexts fail rather than count as passed. Fast smoke runs exclude
  this heavy case.

- **Local Python calculation on original record results, for every chat model.**
  Reconstructing compact display tables lost constant columns, singleton
  readings and nested values. `python_exec` now consumes authenticated
  `ToolMessage.artifact` envelopes through injected `ToolRuntime`; code receives
  original rows, metadata and rids without copying a table. Execution uses a
  local Docker SDK backend extending Deep Agents `BaseSandbox`, with no app
  mounts or network, bounded streaming output and explicit container cleanup.
  The QuickJS/`eval`/PTC path, return-repair middleware and per-model
  `code_tool`/`eval_fetch` switches were removed. Disable calculation through
  `DISALLOWED_TOOLS: [python_exec]`; [setup](docs/python-analysis.md) documents
  the local daemon and opt-in Compose connection. The revised synthetic
  [comparison](benchmarks/local_agent/eval_language_results.md) checks named
  cloud models and changes input values before replaying generated code.
  It distinguishes a plausible answer from calculation on the supplied data;
  MiniCPM5-2B still fails that stronger origin check.

### Changed

- **Public guides were too dense and read like translations.** English and
  Chinese setup and model guides now focus on the reader’s task. Concise
  bilingual guides cover data import, tools, device integration and backups;
  detailed engineering and benchmark records remain linked references.

- **The bundled web client follows the harness's work and answer channels.**
  First visible reasoning/answer blocks now reach the interface immediately,
  while subsequent tokens stay batched. The work panel tracks concurrent
  calls, partial results and unfinished steps, preserves the reader's scroll
  position and shows real summary activity in all four languages. Stop aborts
  reception, and question-bound callbacks cannot close a newer response.
  Copy includes final text only and acknowledges successful clipboard writes.
  The refreshed static bundle comes from `mirobody-web` commit `937eb1b`
  (`feat/harness-thinking-experience`).

- **Chat work stays in the thinking panel.** A model could narrate a lookup
  before emitting its tool call, and that prose became part of the final
  answer. Native reasoning now streams immediately while ordinary text waits
  for its model step to complete: tool-step narration is reasoning, and only
  final replies become answer text. History and future speech consumers read
  that answer channel. Chat models request thinking through their supported
  transport; utility extraction keeps its separate policy. Endpoint probes
  report whether reasoning is actually visible.

- **The hosted way to use your own records is named.** The READMEs offered
  self-hosting and a synthetic demo, but nowhere to go with your own records
  without running anything, and `demo/README.md` still promised a free-trial
  sign-in on the walkthrough that no longer exists. That place is Theta,
  which runs on Mirobody, on the web or as a mobile app; the Chinese README
  also names the mainland China edition, chat.mirobody.cn and its WeChat mini
  program. Both READMEs gain a row in "Choose where to start", and SECURITY.md
  drops the retired platform.mirobody.ai from its hosted-products list.

### Fixed

- **The model doctor mislabelled Responses settings as unused.** The shipped
  OpenAI entry's transport, output, storage and reasoning-context fields now
  pass the configuration diagnostic; misspelled settings remain reported.
- **The Docker smoke check confused authenticated and anonymous discovery.**
  Anonymous tool discovery now omits the Bearer token, and the expected tool
  set includes the optional knowledge pair only when its source is available,
  using the same YAML configuration overlays and environment precedence as
  the server.

- **Security diagnostics could retain credentials and report content.** HTTP
  helpers now log only response status and error codes, configuration output
  shows credential presence without fragments, and storage failures omit vendor
  exception text. Credential/file correlation handles use a process-local keyed
  digest, so a log reader cannot test guesses against an unkeyed fingerprint.
  Extraction errors return a fixed public sentence. Local file checks retain
  resolved-path containment with an explicit directory boundary. Synthetic
  regression cases exercise traversal, symlinks and diagnostic redaction.
- **Provider account addresses used only 32 bits of MD5.** Distinct provider
  identities could share an internal email and therefore reuse one account.
  New addresses use a 128-bit SHA-256 prefix; existing provider links are still
  resolved before address generation. A regression pins two invented ids that
  collided previously. Mandrill detection now matches its exact SMTP hostname,
  and the test workflow explicitly limits its token to repository reads.

- **A cut medication log suggested an invalid retry.** The shared character-cut
  notice recommended `view=stats`, which `query_medications` refuses. The leading
  cut notice now asks callers to narrow the query using the producing tool's
  supported filters.
- **Early facts could disappear before the summarizer saw them.** DeepAgents'
  inherited 4,000-token tail trim removed early evidence even when its full
  selected history fit the model. Summarization now receives the complete
  redacted input after a budget check, preserving the existing automatic
  trigger and keep settings. Oversized, empty or truncated summaries fail
  explicitly instead of silently dropping history. A real compiled-graph
  contract triggers at least two automatic summaries and checks retained
  early facts, corrections, dates, units and missingness.
- **A repair instruction could hide the calculation's source.** The Python
  tool treated the harness's empty-answer or last-call nudge as a new user
  question and rejected results already fetched in the same turn. Those
  named instructions now preserve the source boundary; a real new question
  still starts a fresh boundary. The same boundary keeps current genotype
  work available during repair while earlier-turn genotype work stays redacted.
- **Python failures now count toward the failure budget.** Its structured
  dictionary artifact was ignored by readers expecting an Envelope object,
  so the work panel lost error/truncation status and consecutive calculation
  failures did not trigger the early final-answer step. Both readers now
  consume the calculator's declared status.

- **A total over many readings had no direct answer.** `view=stats` gave count, min, max and
  average but no sum, so a total over more rows than the raw view returns (a year of exercise
  logs) had to be rebuilt as average times count. Stats now carry `sum` over the same values
  and unit as the average.
- **A result cut at 40,000 characters read as complete.** The cut was said only after the
  rows and the meta line did not mark it. A cut result now says so before its rows and the
  meta line reads `truncated`.
- **A redacted genotype answer could break the next request.** After a
  turn that read genotype data, the guard removed a later answer's tool calls
  but kept their results, so the history held `tool` messages with no call;
  OpenAI-compatible providers reject that with HTTP 400. The redacted answer
  now keeps each call's id and name with empty arguments, both before a model
  call and before memory writes.
- **Common report names resolved to a different test.** `CHOL` answered
  calculated LDL, `Height` a left-kidney ultrasound height and `Systolic` a
  septal-defect peak pressure, so `Height 170 cm` was filed as a kidney
  dimension. They now resolve to total cholesterol, body height and systolic
  blood pressure; `总胆固醇(CHOL)`, `HDL-CHOL` and `Diastolic` resolve too.
- **A dimensionless value ending in 1 lost its last digit.** With the UCUM
  unit `1` (INR, specific gravity, ratios) the value cell's final digit was
  taken for a repeated unit, so `1.021` displayed as `1.02` and `11` as `1`
  in raw, latest, catalogue and statistics rows. A unit that starts with a
  digit is now removed only after a printed space; `170 ms` still shows `170`.
- **A reading of exactly 1 lost its number.** `1` is also the UCUM unity
  unit, so a value cell holding exactly `1` parsed as a unit with no value
  and was stored as narrative. Counts included it while means, minima and
  buckets dropped it: a series 1, 2, 3 counted three readings and averaged
  2.5. A bare number is now always a value; `1.0`, `<1` and the unit
  column `1` were never affected.
- **A mean over readings in two units could be wrong.** It runs on canonical
  values, which were rounded to four places in base units: creatinine at
  80 umol/L and 0.9 mg/dL averaged 0.0001 mol/L (100 umol/L). Without a molar
  mass to join them (albumin in g/L and umol/L, vitamin D in nmol/L and
  ng/mL), g/L and mol/L values were averaged under one unit. Canonical means
  are now unrounded, and such a series gets no min, max or average.
- **Readings in the same second showed the same time.** Raw readings, latest
  values and the records list formatted times to the whole second, so distinct
  device samples (an intraday heart-rate stream, a burst of uploads) were shown
  at one instant. They now keep the stored microseconds, trailing zeros trimmed;
  whole-second times and bucket periods read as before.
- **A tool directory configured by path could lose its tools.** Given an
  absolute path to an importable package, the loader fell back to loading files
  by location whenever the server ran outside the checkout, and every module
  with a relative import was skipped: 4 of the 9 built-in tools, including
  `query_health_indicators`. The directory's own package is now found from its
  ancestry and the existing import roots; the agent and task loaders share it.
  Logical import names survive symlinked package directories and import roots,
  so their modules still load relative helpers outside the checkout.
  When Python imports that package from somewhere else (a source checkout
  beside a non-editable install), the directory resolves as before, so the
  default `mirobody/agent/tools` still reaches the installed copy, and a
  warning names both locations. This also works for a regular package below a
  namespace parent that has no `__init__.py`.

## 1.5.7

### Added

- **The hosted and local walkthroughs can share one synthetic record.**
  `python demo/export.py` exports the seeded readings, source-file hashes and
  view-only family grant without a database or model. Upload samples remain
  separate from the initial record. Each README links to its language's hosted
  demo; obsolete hosted developer-API recommendations are removed.
- **Windows local-model measurements are reproducible from a checkout.** The
  Windows 11 / RTX 5060 tests lived on a benchmark branch with scripts tied to
  an external kit. The repository now carries their synthetic inputs, raw
  speed results and historical quality summaries, plus native CPU/Vulkan/CUDA
  runners and WSL commands. Model weights remain Q8_0; CPU uses 32k/F16 KV and
  GPU uses 64k/Q8 KV. Thread counts and DSpark remain measured options.
- **Try Mirobody before setting up a local server.** The README led with
  Docker and buried the offline engine command. Both editions now start with
  four choices: standardize names with `uvx` and no model key, run the full app
  in GitHub Codespaces with your own key, keep the app, records and models 100%
  local with Docker and llama.cpp, or run the app and records with no container
  at all. The Codespaces configuration no longer needs Docker either: PostgreSQL
  and pgvector install inside the container and the server runs from the
  checkout, so the first page arrives without a multi-gigabyte image pull. It
  forwards only the app, prints the browser-accessible setup link, and asks for
  four cores, because two left a comparable multi-service stack answering in 18
  seconds or not at all. The local-model command and its hardware requirements
  are visible alongside that path.
- **The no-container path is a first-class one.** `codespace_provision.sh` and
  `codespace_start.sh` read as Codespaces-only, so a Debian or Ubuntu machine
  whose network cannot reach a registry had nothing to run; they are
  `scripts/install_native.sh` and `scripts/start_native.sh` now, one pair for
  both callers, and the READMEs list them as the fourth way in. Measured end to
  end on Ubuntu 24.04: `postgresql-16-pgvector` satisfies the schema's
  `CREATE EXTENSION vector`, the demo record seeds 2 accounts and 2019 readings,
  the web client is served from `frontend/`, a PDF upload extracts into three
  new indicators, and the agent answers with `rid` citations. No image is pulled
  at any point. The Chinese edition adds `PIP_INDEX_URL` one step further out:
  pip reads it (verified, `Looking in indexes:` follows it), so a network that
  cannot reach PyPI either can name a mirror.
- **A reading waiting for input can be answered.** `POST
  /api/v1/health-indicators/confirm-code` takes a reading id and a LOINC code
  (or none, for "not a standard test"), keeps it for the printed name and
  recodes matching readings. For `FPG 4.76` with no unit, supply the unit
  explicitly: it is recorded as an amendment, with the original preserved.
  Confirming only the code cannot create a comparable quantity, so a later
  upload still missing its unit continues to wait for input.
- **`mirobody import apple export.zip --into <user id>` stores the export.**
  The command only printed a summary before. It now writes through the phone
  push's path and builds the daily values; a re-import adds nothing, and a day
  also pushed from the phone publishes one of the two, so steps are not doubled.
- **A cited genotype has a citation id.** `query_genetic_data` rows carry a
  `rid` that resolves to the gene, rsID, call and upload file; a model given
  none wrote `r1` anyway.
- **A value the report does not print is marked.** Each extracted
  measurement is checked against the document's text; one the text lacks is
  stored `llm-unverified`, stays in the record, and the agent is told to check
  the file before relying on it. No correct value was flagged across 953 rows
  of the OCR benchmark's stored extractions.

### Fixed

- **Each README offers one demo in its own language.** Both editions showed
  Global and China links. The English README now keeps only the Global demo
  with `lang=en`; the Chinese README keeps only the China demo with
  `lang=zh-cn`. Each edition's top demo link opens its matching language.
- **Numeric evidence lost the sign.** A report's `-4.5` validated an
  extracted `4.5`; matching now preserves signs, leading-dot decimals and
  scientific notation. Range separators follow the parser's grammar, so
  `125--350` ends at positive 350 and `-5---1` at negative 1. An unreadable
  exponent leaves verification unknown instead of aborting a report.
- **An unverified reading became an ordinary trend value.** Raw and latest
  answers kept its modality but catalog, statistics and time buckets lost it.
  Every aggregate now carries the status of the inputs actually selected;
  windows and elected rows prevent an unrelated reading from tainting a result.
  The shipped PostgreSQL gate covers all nine views and seven input/election
  scenarios through the actual observation writer and read view.
- **A ranking fix changed a person into an object.** `weight` became stone
  weight and `temperature` humidifier temperature; the exact-component nudge
  now preserves patient-level measurements and singular/plural ties.
  Platelet count stays a count and transthyretin names prealbumin concentration.
- **A glued name lost its qualifier.** `BloodGlucose-OGTT` became ordinary
  glucose and `TotalCholesterol-HDL` total cholesterol. Abbreviation removal
  now checks whether the suffix changes the measurement, including after
  CamelCase splitting; repeated `HbA1c` still resolves.
- **An export counted overlapping Apple devices together.** The new
  `apple_health_export` stream bypassed hub source selection. It now selects
  one device before aggregation, with Apple Watch ahead of iPhone names;
  same-instant buffer collisions keep the same valid winner, regardless of
  file order or batch boundaries. Re-importing adds no readings.
- **A printed H/L flag disappeared without a range.** Table rules retain
  the copied flag separately, so storing a reading keeps it while still
  refusing an unsupported model judgement.
- **A valid VCF citation looked deleted.** A no-rsID site's `loc:` identity
  contains another colon; citation keys now preserve it. The chat renderer
  also exposes minted ids when a service supplies fixed columns.
- **Confirmed unitless values vanished from statistics.** A user alias
  bypassed the unit gate and put a NULL canonical value in a standard series.
  Both resolver and alias coding now keep such quantities waiting for input.
- **These regressions were absent from the shipped gate.** Named synthetic
  resolver, collection and confirmation tests now run from a clone. CI runs
  a PostgreSQL 17 write/read gate for normal and stacked pull requests;
  `docs/testing.md` gives the database command and isolation contract.
- **Globulin answered a binding protein.** `球蛋白`, `Globulin` and `GLB`
  resolved to 14016-0 (thyroxine bound to TBG) or 13967-5 (SHBG): a row whose
  component only contains the word outranked the one whose component is the
  word. It no longer does. On the 7,354-case set the wrong-rate falls from
  0.030 to 0.009 at the same coverage (checkup 0.025 to 0.006), and `urea`
  now answers 3091-6 in all four languages instead of urea nitrogen.
- **An enzyme printed in `IU/L` was refused.** LOINC files enzyme activity
  as catalytic concentration and `IU/L` admitted only the arbitrary kind, so a
  chemistry panel in `IU/L` lost ALT, AST, ALP, GGT, LDH and CK.
- **Report spellings that resolved to nothing.** `丙氨酸氨基转氨酶`,
  `天门冬氨酸氨基转氨酶`, `γ-谷氨酰基转肽酶`, `r-GT`, and glued CamelCase names
  such as `TotalCholesterol`, `HemoglobinA1c` and `AlanineAminotransferase-ALT`.
  The CamelCase split never touches `eGFR`, `HbA1c` or `IgG`.
- **A flag the report did not print.** An outpatient note's 4.76 mmol/L
  glucose, with no range, was stored `high` on the model's say-so. A
  measurement's flag now needs a printed range or a printed marker
  (`6.49↑`, `5.6 H`).
- **A self-hosted server named hosts outside it.** The built-in device
  providers answered with logo URLs on Theta's CDN, and CDA with hl7.org; the
  web client ships those logos, so `logo` is now empty for them.
- **Physical-exam sites answered unrelated assays.** `胸廓` resolved to a breast
  aspirate's microscopy and `口腔` to a 1-hour glucose challenge; 21 body-site and
  department words now refuse. Found by the end-to-end run on a real checkup.
- **`mirobody doctor --probe` misread Ollama twice.** It failed a server
  listing `minicpm5-2b:latest` and passed a GLM-OCR that never stopped. The
  local-models page also said a 4k Ollama context truncates silently (it
  returns HTTP 400) and called Ollama fastest (it runs llama-server: 88.5
  against 88.7 tokens a second).
- **The registry fallback tries Google's Docker Hub cache first.** `mirror.gcr.io`
  is operated by Google Cloud and documented as such, and it is one of the two
  mirrors measured serving both images this stack pulls. The list was one entry
  long, `docker.1ms.run`; it is now those two, in that order. Candidates were
  measured rather than collected: `docker.m.daocloud.io` serves `hello-world`
  and then 404s `thetahealth4mirobody/mirobody`, so a probe on the smallest
  image is not evidence a mirror can serve the app, and the mirrors that headed
  every published list (USTC, NetEase) are closed.
- **Turkish all-caps names resolve.** `TRİGLİSERİT` answered nothing and
  `GLUKOZ (AÇLIK)` answered plain glucose with the fasting qualifier dropped:
  Unicode casefolding turns `İ` into `i` plus a combining dot above, and `I`
  into `i` where Turkish reads `ı`, so an all-caps report folded to a key no
  Turkish row ever produced (Discussion #137). Reading the i's the other way is
  now a last-resort spelling in `lexical.turkish_i_variants`, tried after the
  term as written. Coverage 321/321 -> 325/325, the four all-caps cases pinned.
- **`docs/quickstart.md` said `mirobody dev` does not serve the web client.**
  It does, whenever it runs from a repository root: `utils/config/http.py`
  mounts `frontend/` as soon as that directory exists in the working directory.
  Measured in a Codespace, `GET /` returns the built page over `dev`; only a
  `pip install` outside a checkout gets the API alone. The old text sent a
  reader to Docker for a UI they already had.
- **The registry fallback was undocumented.** `deploy.sh` has tested the
  daemon's access to Docker Hub since 1.5.3 and written `DOCKER_MIRROR` into
  `.env` when the test fails, but nothing said so, and neither README named the
  key. Both editions now do, the troubleshooting table has the row, and the
  checkout path records that PostgreSQL can come from the distribution's
  packages instead: `postgresql-16-pgvector` on Ubuntu 24.04 satisfies the
  schema's `CREATE EXTENSION vector`, measured.
- **Failed Windows benchmark runs no longer look successful.** HTTP failures,
  unfinished streams, startup timeouts and failed load/run commands now fail
  the runner and retain diagnostics instead of reusing an old measurement.
  The two speed probes share one implementation and the production template;
  CPU experiments restore the prior service configuration. Public regression
  gates exercise these failures without downloading a model.
- **The Windows native-model instructions use a Windows drive checkout.**
  The English and Chinese guides required a UNC working directory that the
  measured native launcher refused. Both now name a local drive path and link
  the benchmark's reproduction commands and hardware limits.
- **The contributor docs counted the tests of 1.5.4.** `AGENTS.md`,
  `CONTRIBUTING.md` and `docs/testing.md` said 332 tests in four modules. A
  clone with `[app]` collects 731 in thirteen, and `docs/testing.md` now
  describes each module and what skips without `[app]` or a database.

## 1.5.6

### Changed

- **The small local model gets 64k of context on a GPU; a CPU keeps 32k.**
  At 24,000 input tokens a turn compacted after a few report pages and read
  them again. `docker/local-models.ini` now serves MiniCPM5-2B at 64k with an
  8-bit KV cache, in the memory 32k took at 16 bits. The new
  `docker/local-models-cpu.ini`, which `llama_cpu` mounts, keeps 32k at 16 bits:
  on four x86 cores an 8-bit cache read a prompt at 13 tokens/s against 48. The
  agent reads the model server's context and fits its input window to it. On
  the 24-question evaluation the small size passed 23 in each of three runs on
  a Mac and 22 in each of three on Linux, at a peak of 7.1–7.5 GB against 7.7.
- **The time and the answer language reach the model just before the
  question, in the question's language.** They were in the system prompt,
  which changed every hour and with every language: llama.cpp read 5.2k tokens
  again where it now reads 47. Tools also load in name order on every machine.
- **The agent no longer offers `write_file` or `edit_file`.** Every mount is
  read-only, and no model used them in 570 evaluated answers.
- **Windows is documented as measured** (`docs/local-models.md`): a
  `llama-server` on Windows is reached through `host.docker.internal` with no
  `--host` and no firewall rule, and an RTX 50 card needs a CUDA 13 build.

### Fixed

- **MiniCPM5-2B saw its earlier tool calls in a form it never writes.**
  llama.cpp's template wrote a list argument as `blood pressure血压`.
  `docker/minicpm5-2b.jinja`, which both presets serve, writes
  `['blood pressure', '血压']`, as the model and its training do.
- **A small local model stuck in a loop now answers.** Five failed tool
  results in a row end the tools for the turn. A top-level `return` in `eval`,
  a SyntaxError in QuickJS, is retried inside a function. A local model is no
  longer told where compacted history went: it read that file page by page
  until the turn ran out.
- **The setup page chooses small or large when `.env` names the model
  server.** `deploy.sh` writes `LOCAL_BASE_URL` for the compose model
  services, and every local choice answered 409. Only another address is
  refused now.
- **Numbers written against Chinese text or a unit are traced.**
  `kernel.citations.check` did not read `体重65.2kg`. It now does, and it
  reports a `<statement>` left open.
- **`deploy.sh` finds the Docker Hub mirror behind a partial daemon mirror.**
  A cloud host's daemon mirror served `hello-world`, the probe, and not the
  database image, so no mirror was set and `docker compose up` failed. The
  probe is now the database image itself.
- **`deploy.sh` finishes on Docker Compose 2.32.** The worker's
  `healthcheck: disable: true` made `compose up --wait` fail ("has no
  healthcheck configured") with the stack up, so the script stopped before
  printing where to open it. The worker now has a check that passes while it
  runs.
- **A photo sent in chat reaches a text-only local model as its text.** A
  stale "not known" answer about whether the server sees images sent the
  photo itself, and the turn failed with a 500. Chat now asks the server
  again, and sends the OCR text unless the server says it sees.
- **An imaging report gives its findings on the small local model.**
  MiniCPM5-2B read an ultrasound report as 0 to 2 of its 6 findings. With an
  imaging example in the extraction prompt it reads all 6, and a check-up
  book gains 49 exam and ultrasound findings.
- **A unit printed in the value cell is shown once.** An ECG report's
  "170 ms" sat beside its unit column and read "170 ms ms" on the Data page,
  in the agent's tools and over MCP.
- **A chart whose closing fence sits on the JSON's last line draws.**
  MiniCPM5-2B wrote `…]}```` there; markdown did not close the block, so the
  chart was empty and the text after it was lost.

## 1.5.5

### Added

- **Turkish lab-report spellings resolve.** `Total Kolesterol`, `HDL Kolesterol`
  and `Trigliserit` resolved to nothing, and `Glukoz (açlık)` landed on plain
  glucose with the "fasting" qualifier lost. Each is now one row in
  `resolver_overrides.tsv`, with a must-not pattern in `test_engine_coverage.py`
  so a wrong neighbour (HDL vs total cholesterol, fasting vs plain glucose)
  fails. Turkish all-caps spellings of an i or ı are not covered:
  casefolding turns `İ` into `i` plus a combining dot and `I` into `i`, never
  `ı`, so `TRİGLİSERİT` resolves to nothing and `GLUKOZ (AÇLIK)` to plain
  glucose (Discussion #137).
- **Every number in a chat answer cites its source.** Each row a record tool
  shows carries a short id (`r3`) kept per conversation, and the answer cites
  it in the LongCite form; the web client draws a numbered chip that opens the
  reading, its date, range and file. A deleted reading resolves to "gone", and
  `kernel.citations.check` finds every number that is not traced. Over 28
  answers from six models (DeepSeek, Qwen, Claude Sonnet, GPT, Gemini,
  MiniCPM5-2B on llama.cpp) to three questions, one cited an id no tool had
  shown and one cited the wrong row; the check flagged both.
- **General medical knowledge comes from cited sources, not memory.**
  `search_medical_knowledge` and `read_medical_source` search a local index
  of MedlinePlus topics and lab test pages and FDA labels (`mirobody fetch
  knowledge`, about 15 MB; the Docker image ships one), plus PubMed and
  ClinicalTrials.gov with `KNOWLEDGE_ONLINE: true`, which sends only the query
  words. They read no record, so a signed-in MCP client gets them too.
- **The Ask page shows the work as it happens.** The reasoning streams into a
  panel and each tool call is a step in the reader's language ("Looking up
  your health data · LDL"), folded to one line when the answer starts. The
  status line above an answer was English only and named raw tool names.
- **The local-model evaluation covers the knowledge tools and cited
  answers**: six more questions, a citation check on every answer, and a
  2026-10-10 round comparing MiniCPM5's sampling, thinking and quantization,
  two Gemma 4 models and five cloud models (`benchmarks/local_models/`).
- **The system prompt says where each model runs:** on this machine, on your
  own network, or sent to a named cloud host.

### Changed

- **The small local size runs MiniCPM5-2B at Q8_0.** Two runs each graded 229
  and 225 of 248 against Q4_K_M's 212 and 194, and on 4 CPU cores it reads a
  prompt faster (142 against 94 tokens a second) and writes as fast. The
  download grows from 3.0 to 4.1 GB; the sampling stays at temperature 0,
  which graded higher than the model card's.
- **The current time is the system prompt's last line.** It was the third,
  so the first question of each hour read the whole prompt again (8.9k tokens
  for MiniCPM5-2B, 144 s on 4 CPU cores); now it re-reads 5.3k.
- **Every chat model reasons between its tool calls.** `AGENT_THINKING`
  (default `medium`) sets it, a `MODELS` entry's `thinking_level` overrides
  it, and OpenRouter and llama.cpp now get their own switches.
- **`eval` may fetch records per model.** The shipped `local` entry sets
  `eval_fetch: false`, so a small model queries first and then computes.
- **The local model declares its context** (`profile: max_input_tokens:
  24000`), and a large tool result is paged to a file at a size derived from
  it rather than deepagents' fixed 80,000 characters.

### Fixed

- **The prompt named a function `eval` does not have.** It told models to
  call `tools.query_health_indicators` inside `eval`, which exposes only
  `tools.queryHealthIndicators`; on the evaluation 16 of 60 DeepSeek and
  GPT-6 Luna answers spent a call on "not a function" first.
- **A reasoning model saw its own reasoning again within a turn.** The
  `reasoning_content` of earlier tool rounds in the same turn was dropped from
  the request; it is passed back now (verified on llama.cpp, DeepSeek,
  DashScope and OpenRouter).

## 1.5.4

### Upgrade notes

- **The reading tables 1.5.0 replaced are dropped.** `th_series_dim`,
  `fhir_indicators` and `standard_indicators_device` never held a reading and
  go at the first boot. `th_series_data` (renamed `th_series_data_retired_15`
  in 1.5.0), which held every reading before 1.5.0, goes only once every row
  in it is proven moved: `mirobody migrate-observations` marks a row moved
  when a row with the same fingerprint is in the observation model, and the
  table is dropped, by that command or at the next boot, when no other row is
  left. Rows the person deleted go with it. Upgrading from 1.4.x, or from
  1.5.0–1.5.3 if the table is still there: after the first boot, run
  `docker compose exec mirobody mirobody migrate-observations` until it
  reports the table dropped; it says which rows keep it and what to do. If
  you ran it on 1.5.0–1.5.3 and have erased readings since, run it with
  `--verify-only` first: nothing recorded those erasures, so a plain run would
  write them back. That run writes nothing, marks what is already moved and
  counts the rest.
- **The app answers on `127.0.0.1` unless `MIROBODY_BIND` says otherwise.**
  `compose.yaml` published port 18060 on every interface. It now publishes
  `${MIROBODY_BIND:-127.0.0.1}:${MIROBODY_HOST_PORT:-18060}`, as it already
  did Postgres (Security, below).
  - Anything that reached the app from another machine needs
    `MIROBODY_BIND=0.0.0.0` (or one address of this host) in `.env`, then
    `docker compose up -d`, after reading SECURITY.md. That includes a
    browser elsewhere on the network and a phone posting to `/apple/health`.
  - A reverse proxy on the same host reaches `127.0.0.1` unchanged.

  To tell: `docker compose config` shows `host_ip: 127.0.0.1` on the app's
  port.
- **The pre-1.4.1 configuration spellings are no longer read.** These were
  still read as their successors, from a file and from the environment:
  - `PROVIDERS` and `PROVIDERS_DEEP` (now `MODELS`);
  - `PROMPTS_DEEP` (now `PROMPTS`);
  - `ALLOWED_TOOLS_DEEP` (now `ALLOWED_TOOLS`);
  - `DISALLOWED_TOOLS_DEEP` (now `DISALLOWED_TOOLS`);
  - `DEFAULT_PROVIDER` and `DEFAULT_PROVIDER_DEEP` (now `DEFAULT_MODEL`).

  Each is now named once at boot and ignored, like the keys removed
  outright: "config key PROVIDERS is renamed `MODELS` (a provider is a
  device); it is being ignored." Rename them before upgrading.

  `WHOOP_CONCURRENT_REQUESTS` and `WHOOP_MAX_DETAIL_RECORDS` are no longer
  read either, with no warning. The layer that read them, WHOOP's second
  fetch of every record, is gone.
- **`LOG_ENCRYPTION_KEY` is retired.** It encrypted an `encrypted_info` log
  field that nothing sets.
  - `deploy.sh` no longer generates it, `mirobody dev` no longer sets it,
    and the quickstart no longer names it.
  - Boot no longer logs "LOG_ENCRYPTION_KEY is not set" at ERROR where it
    was missing.
  - An old value in `.env` is ignored without a warning and can be deleted.
- **A default `config.yaml` is read and never rewritten.**
  - Before: `Config.init` took any `config.yaml` in the working directory
    as Mirobody's defaults. It wrote every plaintext
    `*_KEY`/`*_PASSWORD`/`*_TOKEN` value back encrypted, under an all-zeros
    key when `CONFIG_ENCRYPTION_KEY` was unset.
  - `mirobody parse`, the MCP stdio server and `POST /api/standardize` all
    reach `Config.init`, so running one in another project's directory
    rewrote that project's `config.yaml`. The same write-back reached a
    checkout's tracked `config.yaml` and the wheel's shipped defaults.
  - Now a working-directory `config.yaml` counts only with
    `config.llm.yaml` beside it, and the default file and its INCLUDEs are
    never written.
  - A file the caller names is still encrypted in place: `mirobody serve
    extra.yaml`, `config.{ENV}.yaml`, a `*.key.yaml`.

  A plaintext secret in the default `config.yaml` now stays plaintext, so
  keep secrets in one of those named files.
- **`POST /api/share/share/deactivate` answers 404.** The doubled-prefix
  alias is gone; `/api/share/deactivate` is the route.
- **Device links that need action after the upgrade.**
  - **Garmin.** Accounts linked before this release stored an empty
    Garmin user id, and pushes are matched to accounts by that id. They
    must relink before their pushes match. To tell:
    `health_user_provider.username` is non-empty for `theta_garmin`.
  - **CUSTOMIZED links.** `connect_info` was stored in plaintext and is now
    encrypted; a plaintext value is not read, so such a link must be made
    again. Only plugins use this link type; the shipped providers do not.
    The old soft-deleted rows keep their plaintext until a migration clears
    them.
  - **Leftover `vital_*` rows.** The filter that hid them is gone. A
    deployment that still has them should run `UPDATE health_user_provider
    SET is_del = TRUE WHERE provider LIKE 'vital\_%'`.
  - **Oura, WHOOP and Garmin re-pulls.** A reading's identity is now the
    vendor's record id (Fixed, below). Rows stored before keep their old
    identity. So the first re-pull after the upgrade stores one more copy
    of each reading still in the pull window, and none after.
- **Reply codes that changed.** Each reply is still `{code, msg, data}`. The
  web client reads only `code === 0` and `data`, which are unchanged for a
  success.
  - A care-circle denial that reaches the app handler: `code` 403 (was
    -403), status 403 as before.
  - The data-distribution and uploaded-files routes: a refusal is 403 (was
    -2), a failure 500 (was -2 and -1).
  - Deleting files: 400, 404 or 500 with an empty `data` (was 1).
  - The share routes: `{code, msg, data}` with a fixed sentence under the
    code they already used.
  - The chat endpoint: a body that is an empty object is -1 "Invalid request
    body." (was -2).
  - `/personal/mcp` for a deleted account: -3 "Not a valid session." (was -4
    "Invalid user ID."), both 401.
  - The OAuth refresh grant's `error_description` names the JWT library's
    exception type, not its text.
  - `PUT /api/user/settings` writes only the fields sent (Fixed, below).
  - Linking a device provider that is not registered answers 400 (it was
    answered as a successful link).
  - A device webhook whose payload saved nothing answers an error (was
    success), so the vendor retries.
  - `GET /google` is a prefix left from the removed Sign in with Google. It
    now gets the web client's page, as any path without a backend owner
    does, instead of 404.
- **Log fields an operator's dashboards may read.** The PHI filter now runs
  on every handler (Security, below).
  - Only the `extra` keys in `kernel.ops.LOG_FIELDS` survive.
  - A message over 300 characters is cut ("… [N chars truncated by
    PHIFilter]").
  - `execute_query` logs `row_count` and `duration_ms` (were `records` and
    `time_cost`) and `param_count`.
  - SQL statements log at DEBUG, not INFO.
  - HTTP lines log `status`, `error_code`, `request_id`, `duration_ms`,
    `size_bytes`, `result_type`, `count` and `content_types`. They no
    longer log the client address, `X-Platform`, `X-Ver` or a redirect's
    `Location`.
  - A route failure logs "<action> failed: error_type=…" from the
    `mirobody.server.envelope` logger, not the router's.
- **A device provider plugin implements the smaller contract.**
  - `pull_from_vendor_api(credentials, days)` is abstract and replaces
    `(username, password)`.
  - `format_data` is abstract again, so a provider without it no longer
    loads.
  - `is_data_already_processed` is removed.
  - A provider declares `raw_table`, `pull_interval_hours`, `pull_days` and
    `backfill_days`. The pull task reads the interval from the provider;
    there is no table of intervals by slug.
  - `mirobody.collect.TimeUtils` is removed. It answered a missing time with
    now().
  - From `collect.base`, `AuthType` (use `LinkType`), `setup_platform_system`,
    `get_platform_manager` and `setup_platform_system_async(providers=)`
    are removed.

  `docs/provider-guide.md` is the reference, and the example plugin
  implements the new signature.
- **Python names removed or moved**, each with what replaces it:
  - **`mirobody.utils`:**
    - `utils.sse.ping_while_pending` (the chat stream writes its own
      heartbeat); `utils.tasks.pending_count`;
      `utils.file_types.IMAGE_MEDIA_TYPES`,
      `is_excel_file`, `is_document_file`, `is_text_file` and the
      `EXCEL_*` and `DOCUMENT_*` sets (`documents.detect.kind` routes an
      upload);
    - `utils.log.init_log_tqdm` and `TqdmLoggingHandler`; the `secret_key=`
      parameter of `init_log`, `init_log_console` and `init_log_file`, and
      `LogConfig.secret_key`;
    - `Config.get_mcp_options()` and `Config.get_agent_options()` (read
      `config.mcp_tool_dirs` and `config.agent_dirs`); `Config.refresh()`
      takes no argument;
    - `execute_query(**kwargs)`, whose unknown keywords were dropped
      silently; `PostgreSQLConfig.get_async_client()`,
      `utils.config.doctor.provider_report()` and `LocalStorage()` lose
      their unused arguments; `utils.crypto`'s `key_hex=` is `key=`;
    - the scheduler's lock-duration plumbing: `PullTask(lock_duration_hours=)`,
      `PROVIDER_LOCK_DURATIONS`, `custom_lock_duration`, and the lock
      manager's `force` and `lock_duration_hours`;
    - its status and manual-trigger surface: `get_status`, `get_full_status`,
      `get_lock_status`, `get_task_stats`, `manual_trigger`,
      `Scheduler.trigger_task`, `get_task`, `ScheduleType.MANUAL`,
      `clear_last_execution_timestamp`, `save_task_stats`;
    - `EphemeralStore.delete_if_value`.
  - **`mirobody.utils.llm`** (vision):
    - `unified_file_extract(path, ...)`, the `FileProcessor` shim,
      `clean_json_response` and `openai_compatible_file_extract` are
      replaced by `vision_extract(image, mime, prompt, *, provider, model,
      json_mode, max_tokens)`, which reads one image held in memory; an
      empty answer raises `ImageNotRead`;
    - `backends_anthropic.client_for` is
      `AIClientManager.anthropic_for_spec`;
    - `utils.llm.hipaa_policy` (`export_to_env`), and the package's
      `__version__ = "2.0.0"` and `__author__`;
    - `documents.render.pdf_pages_as_images`, `documents.detect.is_document`
      and `documents.extract.pdf_text_layer`.
  - **`mirobody.server`:**
    - `Server()` no longer takes `mcp_server_url` or `api_keys`, and takes
      `tool_dirs` and `agent_dirs`;
    - `mirobody.server.routers.middleware` is gone; its four start-up
      awaits are `bootstrap.start_schedulers()`;
    - `server.middlewares.lacks_second_factor` and `aal2_required_response`
      are now in `mirobody.user.auth.bearer`.
  - **The agent and MCP layers:**
    - `agent.checkpointer.close_checkpointer` (the saver lives for the
      process);
    - `filesystem.parser.FileParser` and `PreparedFile` (the module is
      `parser.extract_text`); `filesystem.coercion.coerce_to_list` and
      `coerce_to_bool`; `PgFilesystemBackend(session_id=)`;
    - `McpService(protocol_version=, **kwargs)`;
      `tools.genetic_service.NO_CALL`.
  - **`mirobody.collect`:**
    - `collect.lookup_extracted_text`;
    - `observations.erase(name_pattern=)` is `name_contains=` and takes the
      plain name; `observations.Report.written` (use `inserted`);
    - `collect/ingest/services/base.py` (`BaseHealthService`), with
      `TYPE_MAPPING`, `get_service_name` and
      `StandardHealthService.normalize_health_data_unit`;
    - `RepairReconciler.reconcile(user_timezone=)` and
      `HealthDataRepository.sweep_th_series_data_repair`; the repair
      result's `th_series_soft_deleted` key is `observations_retracted`;
    - in `collect/files`: `ContentExtractor`;
      `genotype_format.genotype_of` and `rows`;
      `TempFileManager.create_temp_file_from_content`;
      `FileDbService.TABLE_NAME` and the module-level `file_db_service`;
      `file_upload_manager.websocket_file_upload_manager` (call
      `get_websocket_file_upload_manager()`); `update_message_content`;
    - `regenerate_file_url(file_key, original_filename, content_type)` is
      `(file_key, content_type)`;
    - `extract_indicators_from_text` loses `progress_callback`,
      `ocr_db_id`, `source_table`, `save_to_db`, `file_name` and
      `comment=`, and requires `file_key`;
    - `save_indicators_to_db` raises on failure and returns the
      `observations.Report`.
  - **`mirobody.translate`:**
    - `translate.get_all_units_info`; `canonical_units.STANDARD_UNITS`,
      `UnifiedUnitConverter`, `INDICATOR_SPECIFIC_CONVERSIONS` and the
      module-level `canonical_units.convert_unit` (use
      `translate.terminology.convert_unit` or `mirobody.units.convert_value`).
      `UNIT_CONVERSIONS` stays, same shape, every factor now from
      `mirobody.units`;
    - `value_scale.SCALE_COMPAT`, and the `semiqn` row of `GATE_SCALES`;
    - `StandardIndicator.identifier` (use `.value.name`),
      `VALID_INDICATORS` and `_INDICATOR_LOOKUP`;
    - in `translate.aggregate`: `register_custom_rule`,
      `get_source_indicators`, `TimeWindow`, `AggregationType`,
      `ProcessingStats`, `AggregatorProtocol`,
      `windows.all_windowed_names`, `AggregationRule.time_window`,
      `enabled` and `priority`, the `AggregateIndicatorService(aggregator=,
      db_service=)` arguments, `process_incremental(user_id=)`,
      `AggregateDatabaseService.batch_save_summary_data(batch_size=)`, the
      translate tasks' `get_task_info`, and the package-level re-exports;
    - a failed `process_incremental` answers `error_type`, not `error`;
    - `start_aggregate_indicator_scheduler()` takes no argument.
  - **`mirobody.kernel`:**
    - `tools.fault_text` puts the error kind (`unavailable`, `no_data`,
      `invalid_arguments`) in `error_kind`, where it put the fault kind
      (`transient`, `not_found`, `bad_arguments`);
    - `RetryLedger`'s refusal says `repeated_call` (was `retry_refused`);
    - `timeout`, which nothing produced, is gone from `ERROR_KINDS`;
    - `decoders.whoop.canonical_type` and its plural aliases are gone;
    - `decoders.apple_export.Counts.skipped_types` is gone.
  - **Device link requests** carry `return_url` only. `redirect_url` and
    `default_return_url`, which no shipped provider read, are no longer
    passed.
- **Library answers that change for the same input.** Recorded results may
  differ after an upgrade; details are in Changed and Fixed.
  - **Units.** `units.normalize_unit` gives `None` for `寸` and `尺`,
    `meq/(24.h)` for `mEq/24h` and `meq/kg` for `mEq/kg`.
    `units.canonical_unit("mm[Hg]")` is `"Pa"` (was `None`).
    `units.convertible("[degF]", "Cel")` is `True`, while
    `conversion_factor` stays `None` for that pair.
  - **Values and zones.** `classify_value("-2.5")` is `"qn"` (was `"nar"`).
    `series.zone("UTC+08:00")` is a fixed-offset `datetime.timezone` (it was
    UTC, a `ZoneInfo`), and `meds` reads an empty zone as UTC where it
    raised.
  - **Resolver and quality gate.** 192 `resolve()` answers built on a
    blocked category word are withdrawn. `quality.reconcile_unit` converts a
    °F or kJ reading where it reported a dimension conflict, and returns a
    `ReconciledUnit` that equals the old tuple.
  - **Medications.** A plan combining a once-daily and an as-needed
    instruction names its daily slot `day`, not `day#0`.
  - **Decoders.**
    - Garmin's table is keyed `stressDetails`, `pulseox` and
      `allDayRespiration` (were `stress`, `pulseOx` and `respiration`).
    - WHOOP accepts its own names only.
    - Apple emits `sleepAnalysis_Asleep(Total)` beside each asleep stage,
      and a HealthKit fraction as percent.
    - `parse_ts_smart` reads an explicit `Z` or `+00:00` midnight as UTC.

### Added

- **`skills/`: two skills for someone else's agent.** `npx skills add
  thetahealth/mirobody --skill <name>` drops one into Claude Code, Codex,
  Cursor or Gemini CLI. `translate-health-data` turns lab documents, an Apple
  Health export, symptoms and units into LOINC, UCUM and ICPC-3 rows and FHIR
  Observations; `mirobody` runs the Docker stack and connects an agent to it
  over MCP. `.claude-plugin/marketplace.json` offers the same two as a plugin
  for Claude Code and for Codex, which reads that file as it is.
  `mirobody/tests/test_skills.py`
  re-runs every code, subcommand, Compose service and number the prose
  quotes, and pins six category terms that must stay deliberately unresolved.
  The module ships in the wheel and sdist as inspectable release evidence.
- **The first start asks for a model in the browser.** With no key in
  `.env` the stack still starts, and `./deploy.sh` prints a link to `/setup`:
  paste one vendor key, kept only after a real request through it works, or
  choose 100% on this machine. The choice is stored encrypted, applies without
  a restart and never overrides `.env` (nor a key `.env` holds under another
  name, `GEMINI_API_KEY` for `GOOGLE_API_KEY`). Saving takes the
  `SETUP_TOKEN` `deploy.sh` writes, and once a model is set up, a signed-in
  session too: the server prints the link only while none is. A key is
  checked with one real request before it is kept, without changing what
  other requests read meanwhile. Settings › Model returns to the page.
- **A model name is yours to change.** Model names change faster than
  releases. The setup page shows the model beside each key and on the local
  server, and takes another (a local server's are listed to pick from); a
  vendor model is checked with one real request first. In `.env` the same is
  one line, the variable each `config.llm.yaml` entry names as its
  `model_env` (`OPENROUTER_CHAT_MODEL`, `LOCAL_MODEL`, `LOCAL_OCR_MODEL`, …),
  and `deploy.sh` copies it from the command line like a key.
- **Every model can run on the same machine.** `LOCAL_BASE_URL` and
  `LOCAL_OCR_BASE_URL` point the `local` entries at any OpenAI-compatible
  server. The shipped preset runs on llama.cpp's `llama-server`: GLM-OCR-0.9B
  reads documents, and one of two sizes answers, picked on the setup page by
  what each downloads and needs. Small, MiniCPM5-2B, the default: 3.0 GB with
  the reader, 5.7 GB of memory at most, 29 s a median answer on a 16 GB Apple-silicon
  laptop's GPU, 19 of 24 evaluation questions passed (Claude Code grade 215 of 248),
  all 140 printed rows of 12 documents stored with their units and ranges as
  printed, and 22 of 31 journal entries written. Large, Qwen3.8-27B:
  14.5 GB, 20.8 GB of memory at most; on a 48 GB Apple-silicon machine's GPU 22 of 24
  questions passed (grade 240 of 248; small 229 on the same machine and
  record), 139 of 140 printed rows and 29 of 31 journal entries, about two
  minutes an answer. MiniCPM5-1B and Qwen3.5-9B were evaluated and dropped:
  the 1B answered 2 of the 24 questions with every expected fact, and the 9B
  did not fit beside the stack on 16 GB. `docker compose --profile local`
  (NVIDIA) or `--profile local-cpu` runs the server next to the app. With no
  GPU it is minutes, not seconds, and how many depends on the processor. In
  llama.cpp's CPU image on 4 vCPUs (2026-10-07), on a 16 GB Apple-silicon laptop in
  colima's arm64 VM, MiniCPM5-2B read prompts at about 50 tokens a second and
  wrote at about 18, a 6.8k-token prompt was answered in 137 s, GLM-OCR read
  a photographed page in about 17 s, the two models held about 6.0 GiB (so
  Docker needs at least 8 GB), and the tool-call probe passed; on an Intel
  Xeon Gold 5220R (an external review) it wrote 3 to 7 tokens a second and a
  first answer took up to about 15 minutes, the download included. Each model
  server keeps at most 1 GiB of prompt cache, the reader none: llama.cpp's
  default is 8 GiB per model, and two small models filled a 16 GB Mac's disk
  with swap. Both slots of a model share one KV pool (`kv-unified`), so one
  long question can use the whole context: split, a 32k model answered in a
  16k slot and two evaluation questions ended in `ContextOverflowError`, at
  the same memory. A local reply stops at 6,144 tokens (the `local` entry's
  `max_tokens`): nothing below the context bounded it, and on the evaluation
  MiniCPM5-2B wrote on after two questions' tool results until the 600 s
  timeout; a chart answer with its reasoning is about 2k tokens. The
  evaluation, its seed and how to rerun it are in `benchmarks/local_models/`;
  `docs/local-models.md` is the guide. The models download from Hugging Face
  the first time; `HF_ENDPOINT` in `.env` points the `llama` service at a
  mirror.
- **A guide to choosing a model, and the two evaluations behind it.** No page
  compared the local sizes with hosted models on the same cases, or said what
  each costs and who reads the health data with it, and the hosted models had
  last been run on September's eight questions. `docs/model-choice.md`, in
  English and Chinese, puts the small size (MiniCPM5-2B) beside five cloud
  models, DeepSeek V4.1 Flash, Claude Sonnet 5.5, Claude Opus 5.5, Gemini 3.8
  Flash and GPT-6 Luna, on the same 24 questions, 12 documents and 15 journal
  sentences, asked through the product's API of a synthetic record
  (mirobody-gen, seed 7) and graded by Claude Code against a published rubric,
  with the large size's earlier measurements beside them; GPT-6.1 Sol was run
  and dropped (Changed, the cloud models). It says what leaves the machine in
  each mode, including GLM-OCR on the machine with a cloud model answering;
  how to keep OpenRouter to zero-data-retention hosts, one host per model;
  what an answer and a hundred documents cost; and it previews the Mirobody
  model 1.6.0 will ship. Sonnet 5.5, Opus 5.5 and Gemini 3.8 Flash tie at
  247 of 248 on the questions, so the guide separates them by price and
  speed, not by one 24-question set; with the table rules in front of every
  model (c396b4f) four of the references, reading the 12 documents again,
  got 37% less document text in the indicator call and stored fewer readings
  that are on no printed row (about 48 to 26–28; Gemini 47 to 41), a measure
  of the wider header
  vocabulary rather than of the rules being switched on, since the earlier
  runs kept a local OCR route. `benchmarks/local_models/` and
  `benchmarks/local_ocr/` are the two evaluations, with cases, results, every
  grade's reason and the commands to rerun them. The OCR one is why GLM-OCR
  stays the reader: 283 of 303 printed rows stored right, 302 without the
  generator's banner, and none the page does not print (PaddleOCR-VL-1.6 278
  and 12, MinerU2.5 279 and 3). PaddleOCR-VL is the preset's option, switched
  as `docs/local-models.md` says: the `local-ocr` entry's `model` and its
  `ocr_prompts` together. `docs/local-models-roadmap.md` keeps the earlier
  measurements and marks which of its harness steps 1.5.4 took. To tell: the
  README's "Which model" line links the guide, and `docs/README.md` and
  `benchmarks/README.md` list all three.
- **A table is read by its header, without a model**, in every setup: a
  born-digital PDF's tables off its text layer, a scan's from the local OCR
  model's tables pass, a CSV's and a sheet's as they are. With a vendor key
  the vendor's model now extracts readings only from what the rules left; it
  still writes the file's title and summary from the first 8,000 characters of
  the document's text (`FileAbstractExtractor.abstract_from_text`), so the rows are not kept
  from it. Rows under a header the rules know (项目名称 / 结果 / 参考值 /
  单位, Analyte / Result / Unit, a CSV's first line), including two panels
  side by side, are stored as printed and labelled `rules:table@v1`, with only
  the flag the report printed. A row is read only when it looks like a reading
  (a number, `1+` or 阴性 beside a unit and a range); patient details are
  skipped; a value the page's other copy (the text layer, or the OCR's text
  pass) does not confirm, a table of one row per day, and any text outside the
  tables that holds a number or a finding go to the text model.
- **`mirobody doctor --probe` sends one real request per surface** (a tool
  call, a schema-bound answer, an image, the OCR passes) and checks that each
  local server runs the model its entry names. `doctor` reads the setup
  page's choice as the server does, so a deployment set up in the browser is
  not reported as having no model.
- **`POST /files/upload?file=true` files what it stores.** Without the flag
  the route only stores the file, the first step of a chat attachment that
  the turn then files, and its message now says so instead of "uploaded
  successfully". With it, the files land in the record and extraction
  starts, as a Data-page upload does.
- **Library additions.**
  - **In the numpy-only layer:**
    - `series.offset_name`, which spells a fixed offset `UTC±HH:MM`;
    - `series.zone(name, strict=)`, which reads an IANA name or such an
      offset;
    - `meds.SlotKey`, a NamedTuple equal to the plain `(plan_id,
      local_date, slot)` tuple;
    - `MedicationPlan.last_day` and `quality.ReconciledUnit`;
    - `query.reject_view`, the view check both record tools share;
    - `limit=` on `meds.plan_rows`, `log_rows` and `history_rows` (default
      `MAX_ROWS`);
    - `sleepAnalysis_Asleep(Total)` in `metrics.METRICS`.
  - **In `[parse]`:**
    - `utils.config.llm.default_model()`, the one rule for which model a
      turn uses;
    - `utils.llm.vision_extract` and `ImageNotRead`;
    - `engine.parse.ExtractionError`, a `RuntimeError` with fixed
      sentences.
  - **In `[agent]`:** `middleware.ModelCallBudgetMiddleware` and
    `filesystem.naming.disambiguate(width=)`.
  - **In `[app]`:**
    - `observations.merge_accounts`, `retract_unconfirmed`,
      `contains_pattern`, `value_ranges()` and the coding cause
      `CAUSE_CORRECT`;
    - `PostgresHealthQuery.records(notes=)`, whose rows gain
      `observed_start`, `observed_end`, `value_num` and `unit_ucum`;
    - `collect.realign_dose_slots`;
    - for providers: `_platform/http.get_json` and `get_pages` with
      `VendorAuthError`, and `ProviderDatabaseService.mark_reconnect`.

  A replacement agent (`AGENT_DIRS`) receives `may_write` through
  `generate_response`'s `**kwargs`: whether the asker may change the record
  the turn is about.

### Security

Each item below was reproduced before its fix and re-run after it: on a
running server on 2026-10-01, or later by a test that fails on the previous
code (for a log line, the PHI lint). `mirobody/tests/test_security_gates.py`
pins the decisions.

- **MFA covers file links and the upload socket.** The JWT middleware asks
  for a second factor only of a token in the Authorization header. A file
  link (`GET /files/{path}?access_token=`) and the upload socket (`?token=`)
  take their token from the query string, so with MFA on, an account's
  code-only token (`aal` 1) still read its lab report and opened the socket.
  Both now ask the same rule (`user.auth.bearer.lacks_second_factor`): the link
  answers 403 `ERROR_AAL2_REQUIRED`, and the socket is closed with 1008.
- **Passkeys and MFA work once `WEBAUTHN_RP_ID` is set.** `Server.start()`
  never passed `config.get_webauthn_options()`, so the setting never reached
  the server. Settings offered passkeys (`webauthn_supported: true`), but
  there was no WebAuthn service to enrol with, and an account with
  `mfa_enabled` was never asked for a second factor. A deployment that sets
  `WEBAUTHN_RP_ID` now has WebAuthn, and an account that already has MFA on
  and a passkey registered is asked for it. To tell: `/mirobody.json` says
  `__IS_WEBAUTHN_ON__: true`.
- **An upload belongs to the account that started it.** Upload sessions are
  keyed by the client's `messageId`, and the chunk, end and status handlers
  never checked whose session it was. A second account's socket read another
  account's upload status, and pushed a chunk that was processed and stored
  as that account's file. Each handler now checks the session's account:
  another account gets "Invalid upload session" or `not_found`, and cannot
  reuse an id another account holds.
- **The vendor callback redirects only within the deployment.**
  `/api/v1/pulse/{platform}/{provider}/callback?state=success&return_url=`
  answered 302 to any URL, unauthenticated. It now redirects to a path on
  this origin, this origin, the CORS origin, or what the new
  `OAUTH_RETURN_ORIGINS` lists (`utils/http.safe_return_url`). Anything else
  gets the completion page. Not changed: the OAuth `state` is still bound to
  the account, not to the browser that started the link.
- **A placeholder `JWT_KEY` never signs a token.** On loopback the server
  kept the shipped placeholder and only warned, and a token minted with it
  read a demo account's files. A reverse proxy on the same machine puts a
  loopback server on the internet. Every run without a real key now gets
  one made for it, wherever it listens, so sessions end at restart until
  `JWT_KEY` is set; with `PRODUCTION: true`, a placeholder or empty
  `JWT_KEY` stops the boot instead. `deploy.sh` sets one.
- **Response headers, and no API docs in production.** No response carried
  `nosniff`, a frame policy or a referrer policy, and the referrer matters
  here: `/mcp/<token>` and `/share/<id>` are credentials. Every response now
  carries `X-Content-Type-Options: nosniff`, `X-Frame-Options: SAMEORIGIN`
  and `Referrer-Policy: same-origin`. With `PRODUCTION: true`, `/docs`,
  `/redoc` and `/openapi.json` answer 404.
- **Logs and error replies carry no storage keys or exception text.** A
  storage key names its owner (`demo/<email>/...`). The file route and local
  storage logged keys whole. Three user routes logged `str(e)` with a
  traceback, and four returned it to the caller; a driver's message quotes
  the SQL with its bound parameters. They now log a key fingerprint and the
  exception's type, and answer with a fixed message. The PHI baseline loses
  nine entries.
- **The app is published on this machine only.**
  - **Precondition:** anyone on the same network as a default Compose
    deployment.
  - **Impact:** `compose.yaml` published the app on every interface, and
    `config.yaml` gives the two demo accounts a public code (111111, printed
    by `deploy.sh` and offered on the sign-in page). Anyone there could sign
    in as `you@mirobody.ai` and read what was uploaded there, which is where
    the README has a newcomer upload.

  The port is now bound to `127.0.0.1` unless `MIROBODY_BIND` names another
  address (Upgrade notes). For any address other than loopback, `deploy.sh`
  prints the link on it, warns that the public code signs anyone in, and
  points at SECURITY.md. To tell: `docker compose config` shows `host_ip:
  127.0.0.1`.
- **A first factor alone no longer enrols a passkey.**
  - **Precondition:** someone holding the first factor (email code or
    password) of an account with MFA and a passkey.
  - **Impact:** sign-in gives such an account an AAL1 fallback token, so
    that a first passkey can be enrolled. Both registration routes checked
    only that the token was valid. So it registered a passkey of the
    holder's choosing, and `register/verify` answered with an AAL2 token.

  A registration call from an AAL1 token, on an account that already
  requires a second factor, now answers 403 `ERROR_AAL2_REQUIRED`. The web
  client upgrades and retries on that shape. A first enrolment and an AAL2
  session are unchanged. To tell: `register/options` with an AAL1 token on
  such an account answers 403.
- **A care-circle read grant no longer exports the member's genome.**
  - **Precondition:** a care-circle member with a read grant.
  - **Impact:** `GET /api/v1/genomics/export.vcf?target_user_id=<member>`
    streamed every mapped call of the member's active genotype set. The
    readings export has been owner-only since 1.5.3.

  The VCF export now answers 403 "Only the record owner can export it." for
  any record but the caller's, before it reads anything. `export.fhir.json`
  keeps its care-circle read; it is capped at fifty rsIDs a call.
- **Changing someone else's record from the chat takes their write grant.**
  - **Precondition:** a care-circle member with a read-only grant.
  - **Impact:** a chat turn on the shared record checked only the read
    grant. It then filed the turn's attachments into that record and
    extracted readings from them; `POST /files/upload` asks for the write
    grant for the same thing. The `ask_user` date answer redated any file
    key the model named: on the turn's own record with no check, and on a
    third record against the record owner's grant rather than the asker's.

  A turn with an attachment now needs the write grant and is otherwise
  refused with "No permission to add files to this user's record". A date
  answer files only the turn's record's files, and only with the write
  grant. A plain question still needs only the read grant.
- **The attachment note reads only the record's own files.**
  - **Precondition:** any signed-in user who names another account's file
    key in a chat request.
  - **Impact:** the note to the model looked each attached key up with no
    owner filter, so that file's report date and source went into this
    conversation.

  One query now reads the attached keys among the record's live files. An
  attachment with no row of its own adds nothing.
- **An error reply is a fixed sentence, never an exception's text.**
  - **Precondition:** any client. No session is needed for the public share
    link `GET /api/share/{id}`, `/email/login`, the OAuth registration and
    token endpoints, the device webhooks, the theta token route and the
    vendor OAuth callback.
  - **Impact:** replies passed on `str(e)`, which can quote:
    - a database driver's message, the statement with its bound
      parameters. A share id that was not a UUID reached the database and
      came back as its error;
    - an email validator's message, with the address in it;
    - pydantic's message, quoting the readings an Apple Health upload sent;
    - a vendor's or storage backend's response.

    `POST /api/standardize` also echoed up to 200 characters of the model's
    reading of the report.

  These now answer a fixed sentence under the same code and log the
  exception's type:
  - the file, data-distribution, Apple, share and chat routes;
  - sign-in, verification, registration, address binding, renaming and
    deletion, and the passkey ceremonies;
  - the OAuth endpoints and the device provider routes;
  - MCP `tools/call` and the terminology tools.

  An upload's failure reason is now one written for the uploader, or the
  error's type. That applies in the handler's answer, the WebSocket report,
  the socket messages, the file row's `error`, and the deletion's
  `"error"`.

  Specific answers:
  - a share id that is not a UUID answers "Share session not found" without
    a query;
  - a body that is not a JSON object answers "The request body must be a
    JSON object.";
  - a failing MCP tool answers "<tool> failed (<Type>).";
  - `POST /api/standardize` echoes only `ExtractionError`'s fixed
    sentences.

  To tell: `curl 127.0.0.1:18060/api/share/x` answers `{"code": -1, "msg":
  "Share session not found", ...}`.
- **The device OAuth completion page carries one escaped value, posts only
  to this deployment, and holds no token.**
  - **Precondition:** none, since the callback route takes no session; and
    any page that opened the popup.
  - **Impact:**
    - the page put the provider's result, or the exception's text, into a
      `<script>` through `json.dumps`, which does not escape `</`;
    - it put the platform and provider names into JavaScript string
      literals;
    - it sent the outcome with `postMessage(message, "*")`, so any opener
      received it;
    - the OAuth2 callbacks put the first 20 characters of the vendor's
      access token in that outcome.

  The page now carries one JSON value with `<` escaped, and reports a failed
  callback as the fixed code `oauth_failed`. It posts only to this origin,
  the http(s) entries of `OAUTH_RETURN_ORIGINS` and the CORS origin, the
  list `safe_return_url` already accepts. A callback returns the provider
  slug, the stage and the return URL only. An unknown platform or an
  unconfigured provider answers 400 "That provider is not available here."
  To tell: a callback whose provider result holds `</script><script>`
  renders a page with one `</script>`.
- **A CUSTOMIZED device link's secrets are stored encrypted.**
  - **Precondition:** anyone who can read the database or a dump of it.
  - **Impact:** `connect_info` holds every field the provider declares,
    `password`-typed ones included. It was written to its JSONB column in
    the clear, next to the encrypted copy of the same password.

  It is now one encrypted string, decrypted by both read paths. Old links
  must be made again (Upgrade notes).
- **A secret written where a key name belongs is never repeated.**
  - **Precondition:** an operator wrote a key itself in a `MODELS` entry's
    `api_key`, which should name a variable.
  - **Impact:** the key was logged at WARNING on every boot. Through the
    error the agent built from it, it was streamed to any signed-in user who
    picked that model in the chat.

  A reference is now repeated only when it looks like a variable name
  (`[A-Z][A-Z0-9_]*`), and the chat's error is a fixed sentence. To tell:
  the boot warning for such an entry says "(a value that is not a variable
  name)".
- **No response carries a traceback, and every response carries its
  headers once.**
  - **Precondition:** any client; no session needed.
  - **Impact:**
    - with any DEBUG log level, `PRODUCTION` included, a request that raised
      got FastAPI's debug page. That is a traceback, which for a driver's
      exception quotes the SQL and its parameters. Otherwise it got plain
      text;
    - a CORS preflight, an unhandled 500, and every response of a server
      without `JWT_KEY` lacked `nosniff`, the frame and referrer policies,
      and `X-Request-Id`;
    - every answer carried `Access-Control-Allow-Origin` twice, which
      browsers refuse: uvicorn added the configured CORS headers beside
      `CORSMiddleware`'s;
    - "GET,POST" was read as one method.

  Now:
  - two ASGI middlewares stamp the headers on every response, and answer an
    unhandled error with `{"code": 500, "msg": "Internal server error.",
    "data": {}}` and status 500;
  - `debug` is off under `PRODUCTION`;
  - uvicorn gets the configured headers without `Access-Control-*`;
  - the CORS lists are split on ",".

  `PRODUCTION: true` with an empty `JWT_KEY` booted with no JWT middleware
  and no rate limit on the sign-in routes. It now refuses to start, naming
  `JWT_KEY`.

  To tell: a CORS preflight (`curl -i -X OPTIONS -H 'Origin: <the CORS
  origin>' -H 'Access-Control-Request-Method: POST'`) shows one
  `Access-Control-Allow-Origin`, `X-Request-Id` and
  `X-Content-Type-Options: nosniff`.
- **The setup page's state route refuses a token guesser.**
  - **Precondition:** none.
  - **Impact:** `GET /api/setup` says whether the `X-Setup-Token` it was
    given is right. A wrong one was recorded but never refused, so guesses
    were unlimited, while the save route refused after ten in ten minutes.
    The per-client failure list also grew with every guess.

  After ten wrong tokens in ten minutes, a wrong token on `GET` is now
  refused with 429 "Too many wrong setup tokens. Wait ten minutes." At most
  ten times are kept per client. A request with the right token, or none,
  is unchanged.
- **The PHI filter runs on every log handler.**
  - **Precondition:** anyone who reads the server's or the worker's logs.
  - **Impact:** `Config.init` installs the root handlers twice, and the
    filter reached only the first set. So in the server and the worker no
    line was filtered: extras outside `kernel.ops.LOG_FIELDS`, driver
    tracebacks and 40 kB messages went out as logged. Among them, the
    server pool logged every statement at INFO with its bound parameters;
    `update_user_name` binds the person's name.
  - A driver error wrapped in another exception also passed both the filter
    and the `exc_info=not is_driver_exception(e)` guard. The provider base
    class re-raises a failed link that way, as `RuntimeError(str(e)) from
    e`.

  Every root handler now runs the filter. Statements log at DEBUG with
  `duration_ms` and `row_count`, never their parameters. The driver check
  walks the exception's cause chain. To tell: no SQL at INFO, and a message
  over 300 characters ends "… [N chars truncated by PHIFilter]".
- **Log lines carry ids, counts and types, not values.**
  - **Precondition:** anyone who reads the logs.
  - **Impact:** lines logged, among others:
    - a vendor user's address at INFO on every find-or-create, and a whole
      database row;
    - the health scenario a profile was matched to (screening for masked
      hypertension, say);
    - a person's mean glucose and GMI;
    - a refused value ("value 412.5 violates rule <=350");
    - a failed WHOOP save's whole payload;
    - the presigned URL of a stored upload, a link to the document good for
      30 hours;
    - pydantic's message quoting an Apple push, and the measured types an
      Apple push dropped;
    - S3 and OSS failures with the object key, which is a file name;
    - characters of the configuration passphrase, from `get_fernet_key`;
    - the arguments of an invalid tool call, which are the person's
      question;
    - a failed background batch as `ExceptionGroup`, which the driver check
      did not recognise, so the statement and its parameters kept their
      traceback;
    - the public share route's share id, which is the credential;
    - the settings read's `Accept-Language`, and each upload chunk's
      client-sent type.

  These lines now log ids, counts, a key's or token's fingerprint, and
  `error_type=`, with a traceback only for an exception that is not a
  driver's. A storage failure answers "<backend action> failed
  (<ErrorType>)". CI now runs the PHI log lint (Changed).
- **A plugin tool class publishes exactly what its `__tools__` names.**
  - **Precondition:** an MCP client of a deployment that loads a tool class
    from `MCP_TOOL_DIRS`, where the class declares `__tools__` and has
    another public method sorting after its first tool.
  - **Impact:** from the second method on, the class's `input_schema`
    replaced the allow-list. So such a helper was listed in `tools/list` and
    callable over MCP.

  The shipped tools were not affected: the previous loader, run on the
  shipped classes, publishes exactly their seven tools. To tell:
  `tools/list` names only the declared methods.

### Changed

- **The README leads with the result and the Docker path.** Both editions
  ran to 263 lines, with six GIFs and five competing entry points before the
  first command. They now show one recording, then the two commands, with
  local models in a collapsible block (16 GB of memory, the first-answer
  times measured on a CPU). The other recordings, the longer examples and the
  MCP client table moved to the walkthrough, `docs/quickstart.md` and the
  docs site. `docs/quickstart.md` and `docs/local-models.md` gained Chinese
  editions, and local-models now opens with a per-platform quick start.
- **Care-circle and stage diagrams are readable at README width.** The
  care-circle diagram showed internal authorization identifiers; it now shows
  the invitation, each member's own view/edit choice and the managed-record
  handover, with a phone layout. Both diagrams use 18 px or larger text, in
  both languages and themes. Authorization behaviour is unchanged.

- **A born-digital PDF's tables are read off its text layer, without a
  model.** The table rules read only HTML tables, and a text layer writes a
  row as one line of words (`Hemoglobin(HGB) 138 g/L 115--150 02`), so a
  downloaded report (the commonest kind) reached them only through an OCR
  model's tables pass over the rendered page, and without one the extraction
  model read all of it. A text page now also carries the tables its
  characters' positions lay out (`documents/extract.py`, `_layer_tables`),
  whichever model reads the rest: cells split at wide gaps, a cell wrapped
  onto a second line joined, columns by where cells overlap, a table going on
  at the top of the next page under the same columns, a title line over a
  table and a running footer left out. With a document-OCR model, only a text
  page with no such table is rendered for its tables pass. On the seed-7
  corpus's 16 text-layer PDFs (979 printed rows, benchmarks/local_ocr's
  checks) the rules read 0 rows before and 920 now, 919 with the printed unit
  and 918 with the printed range, and no row that is not printed; on the six
  such pages the OCR benchmark ran GLM-OCR on, as many as its tables pass or
  more (34 against 7 on one). What the rules read also leaves the model's text
  more often: a row of word results (`Negative`), a zero-padded lab code
  (`02`), a `#` column and the layer's one-line copy of a header no longer
  keep a read row in it; text handed to the model for those 16 documents went
  from 76,072 to 45,739 characters. To tell: the log line `pdf: …
  layer_table_page_count=N`.

- **The cloud models are the ones vendors ship now.** `config.llm.yaml` still
  named September's: Claude Sonnet 5 and GPT-5.6 Terra. `claude-sonnet`
  (OpenRouter) now runs `anthropic/claude-sonnet-5.5` and `claude` (Anthropic)
  `claude-sonnet-5-5`; `openai` runs `gpt-6-sol` and `openai-utils`
  `gpt-6-luna`, both at `reasoning_effort: none`, the only effort at which
  GPT-6 takes a function tool on Chat Completions or a `temperature`. The
  `gpt` entry, on OpenRouter, runs `openai/gpt-6-luna` (it ran GPT-5.6 Terra):
  on the evaluation in `benchmarks/local_models/` it graded 237 of 248 and was
  the cheapest model measured ($0.0009 an answer), never rate-limited. GPT-6.1
  Sol was tried for it and dropped: even pinned to Azure, OpenRouter kept it
  rate-limited upstream (9 of 24 questions needed up to four retry rounds and
  one never got through; 50 of 140 document rows were never stored), at about
  20 times Luna's price. Nor is it the `openai` entry: OpenAI serves its tool
  calls only on the Responses API, and the agent speaks Chat Completions.
  `openrouter-utils` asks Gemini 3.8 Flash for `low` reasoning, not `minimal`,
  which Google documents as an error on that model; `claude-sonnet` and `gpt`
  send no `temperature`: Sonnet 5.5 answers 400 to a non-default one, and
  OpenAI's GPT-6 guide says to remove it. Still each vendor's newest, so
  unchanged: `qwen3.8-flash`, `gemini-3.8-flash`, `deepseek-flash` (DeepSeek
  V4.1 Flash), `claude-haiku-4-5-20251001`. A model set through an entry's
  `model_env` variable is kept. To tell: `mirobody doctor` names the new ids.
  Measured 2026-10-06 through the product's own calls (a tool call and a
  second round with its result, a schema-bound answer, an image, and the demo
  photo read and its nine readings extracted): every OpenRouter and DashScope
  entry passes. The OpenAI, Anthropic, Google and DeepSeek direct entries were
  checked against each vendor's documentation, not called.
- **The README starts with the first-run page, and says what leaves the
  machine in each mode.** `./deploy.sh` alone is the first command; a GIF
  (English and Chinese) shows the page, a table compares a model key, 100% on
  this machine and the library alone with what each needs, and "Privacy"
  became a per-mode table that names the model download, the image registry
  and its mirror, and what encryption at rest does not cover yet. The README,
  the quickstart, `docs/local-models.md`, the Docker Hub copy and the
  `mirobody` skill name llama.cpp as the local model runtime: the README's
  first paragraph and its mode table say that llama.cpp's `llama-server`
  serves the local models and Mirobody runs none itself. The table gives the
  default size (MiniCPM5-2B with GLM-OCR: 16 GB of memory, no GPU, 3.0 GB of
  models and about 0.7 GB of images to download, minutes a first answer on a
  CPU alone) before the large one (Qwen3.8-27B, about 20 GB).
- **The README links the benchmarks.** ESL-Bench, MedHall-Bench and
  MedHarm-Bench each drew 4,000+ Hugging Face downloads in the 30 days to
  2026-10-01, and none of their cards linked here, nor did either README link
  them, the ESL-Bench paper or `thetahealth/mirobody-eval`. Both editions'
  "Numbers you can check" tables now carry one row for them.
- **Two commands to a running stack.** `deploy.sh` writes a model key given in
  its environment into `.env` (`OPENROUTER_API_KEY=sk-or-... ./deploy.sh`),
  under the variable names `config.llm.yaml` reads, and says where it sends
  data; with `COMPOSE_PROFILES=local` or `local-cpu` it takes none. So a
  first run needs no
  second step; a key added later goes in through Settings › Model, or in
  `.env` followed by `docker compose up -d`. The README (both editions), the
  skills and the Docker Hub copy say so, and name the source tarball as the
  way in without Git. To tell: after that one command, `mirobody doctor` names
  the model each surface uses.
- **The sign-in page offers the demo account while it is seeded.** Only
  `deploy.sh`'s last line and the README said `you@mirobody.ai` / `111111`.
  `/mirobody.json` carries `__DEMO_SIGN_IN__` under the seed's own three
  conditions (the flag, not PRODUCTION, a predefined code), and **Use it**
  fills the Email code tab.
- **Settings' "API Config" is off unless the overlay turns it on.**
  `__IS_API_CONFIG_ON__` defaulted to true, so every self-hosted page offered
  a "Server URL" field that points the page at another server; this one
  serves the page from its own origin. A deployment that hosts the bundle
  elsewhere sets it in `MIROBODY_WEB_CONFIG`.
- **MCP setup is written per client.** The README, the Settings hint and the
  `mirobody` skill told people to paste the personal link into Claude
  Desktop, whose custom connectors connect from Anthropic's cloud and cannot
  reach `localhost`. They now give one line each for Claude Code, Codex,
  Cursor and Gemini CLI (the link as it is), Claude Desktop (through
  `npx -y mcp-remote <link>`), and say ChatGPT and claude.ai need an HTTPS
  address. Run against a stack: Codex 0.153 and 0.159, Claude Code, and the
  `mcp-remote` bridge answered with the right readings and files; Gemini
  CLI completed the handshake; Cursor's entry is its documented form.
- **`uvx --python 3.12`.** With a default interpreter older than 3.12, uv
  resolved `mirobody` 1.0.62 (177 dependencies and no `mirobody` command) or
  failed to resolve at all, because PyPI releases before 1.2.1 still declare
  `requires-python >=3.8` / `>=3.11`. The README, the skills, the Docker Hub
  copy and `server.json` (`runtimeArguments`) now pin the interpreter; pip
  installs say Python 3.12+.
- **Skills.** `translate-health-data`: install into a virtual environment on
  Python 3.12+; with no key, never search outside the working directory (two
  agent runs listed `~/.config` and ran `find ~ -name .env`) and resolve the
  rows it read with `resolve_reading`; what `needs-input` with
  `icpc3:no-match` asks for; `standardize_report` over stdio needs `[parse]`
  and a key. `mirobody`: one stack per Compose name, ports only from `.env`,
  the per-client MCP table, three troubleshooting rows, and Claude Code and
  Codex named in its description. The README (both editions) and
  `skills/README.md` give the plugin install for Claude Code
  (`claude plugin marketplace add thetahealth/mirobody`, then
  `claude plugin install mirobody@mirobody`) and for Codex
  (`codex plugin marketplace add …`, then `codex plugin add mirobody@mirobody`).
  To tell: both install from GitHub (Claude Code 2.1.285, Codex 0.159.2), and
  Codex lists `mirobody:translate-health-data` and `mirobody:mirobody`. Asked
  to code a checkup PDF with no key, it read that skill, searched only its
  working directory and coded 9 of 9 rows as the Claude Code run did.
- **The journal has its GIF.** Step 4 of the README types one sentence into
  Data › Records and shows it become a complaint, two readings and a
  medication, with "no fever" kept out (`docs/images/journal-demo.gif` and its
  zh-CN twin).
- **Docs say what the tree does.** AGENTS.md, CONTRIBUTING.md and
  `docs/testing.md` count 332 tests in four shipped modules, 319 passing and
  13 strict xfails with `[app]` (they said 147 in two); on `[test]` or
  `[test,parse]` 238 pass and `test_security_gates.py`'s 81 skip, and the
  three installs hold 20, 77 and 148 packages (`uv pip freeze`, measured
  2026-10-08); `pyproject.toml`'s note on extras
  names the three runtime extras; `demo/README.md` stops quoting 1.4.4 and
  1.5.0; the README no longer says the docs site is rendered from `docs/`,
  which its MCP page is not.
- **The README leads with the running stack, then the library.** Both editions
  open with the commands that bring the stack up (`git clone`, `./deploy.sh`,
  then the first-run page above) and what a running deployment does; the
  library, the ICPC-3 axis and the genetics tools follow, each with a runnable
  example, and the figures link the public suites under `benchmarks/`. The
  docs site links point at the pages that exist rather than at redirects, and
  `docs/`, CONTRIBUTING and the workflow README name the benchmarks.
  `benchmarks/README.md` is new.
- **A release publishes its Docker image.** The GitHub Release is created by
  the workflow's own token, and GitHub starts no workflow from such an event,
  so `docker-hub.yml`'s `release: published` trigger never fired; the 1.5.3
  image was published by hand. `pypi-release.yml` now calls it as a reusable
  workflow once the version is confirmed on PyPI, a final release is also
  tagged `latest`, and the documentation site is told when
  `DOCS_DISPATCH_TOKEN` is set.
- **The Docker Hub page now has one source of truth.** The image workflow
  publishes the short and full repository description from
  `docs/docker-hub-description.md`; a manual dispatch can rebuild a repaired
  source ref under an existing version tag without moving the release tag.
- **Readings carry the printed range and a flag.** Readings and latest
  values from `query_health_indicators` now include `ref`, the range as
  printed (empty when none was), and `flag`: `high` or `low` as the report
  printed it, or a model's status when the printed value and range agree
  with it, else empty. Without the range a model judged a value against one it
  remembered.
- **`th_series` is gone.** The per-person catalogue was rewritten on every
  write and read by nothing: `catalog()` groups `v_observation` directly,
  150 ms over one person's 149,000 readings. Writes no longer pay for it, and
  the table is dropped at boot.

- **Settings no longer report switches that do not exist.** `GET
  /api/user/settings` answered `privacy` (`dataSharing`, `aiAnalysis`,
  `analyticsTracking`) and `notifications` (`email`, `push`, `weeklyReport`, …)
  as `true` for every account, and `PUT` accepted and dropped them: nothing
  shares, tracks or notifies. Both groups are gone from the answer; a client
  that still sends them is not refused.
- **`deploy.sh` says where each adopted variable sends data, and the local
  profiles take no vendor key.**
  - **Before:** it copied every `api_key`, `base_url` and `model_env`
    variable set in the caller's shell into `.env`, silently, whatever
    `COMPOSE_PROFILES` said. An `export OPENAI_API_KEY=...` in `~/.bashrc`
    sent every question and document to OpenAI after the person chose
    `COMPOSE_PROFILES=local-cpu`, and the setup page then refused local with
    409.
  - **Now** each adopted variable prints one line naming it and where data
    goes.
  - **With `local` or `local-cpu`:**
    - no vendor key is adopted ("Not using OPENAI_API_KEY from your shell:
      with COMPOSE_PROFILES=local-cpu every model runs on this machine.");
    - a key already in `.env` is named as still sending data to its vendor;
    - `LOCAL_BASE_URL` and `LOCAL_OCR_BASE_URL` default to
      `http://llama:8080/v1`, so the setup page needs no click;
    - the run ends by saying the models run on this machine, and which
      service's log shows their download.

  `OPENROUTER_API_KEY=sk-or-... ./deploy.sh` adopts the key as before.
- **The llama.cpp images are pinned to the measured build, and the proxy
  variables are passed only when set.**
  - The `local` and `local-cpu` services ran the floating tags
    `server-cuda` and `server`. They now run `server-cuda-b11429` and
    `server-b11429`, the build the shipped preset was measured on.
    `LLAMA_IMAGE` and `LLAMA_CPU_IMAGE` (now documented, with a mirror
    example) name another.
  - `HTTP_PROXY` and `HTTPS_PROXY` reach the app only when the shell or
    `.env` sets one. They were empty in every container.
  - `docs/local-models.md` explains that "no usable GPU found,
    --gpu-layers option will be ignored" is expected on the CPU image.

  To tell: `docker compose --profile local-cpu config` names
  `server-b11429` and no empty proxy variable.
- **Local-model timings name the hardware they ran on, and the download
  counts the images.**
  - The only CPU figures were a 16 GB Apple-silicon laptop's, in colima's arm64 VM:
    about 18 tokens a second, and a first answer in 2–3 minutes. They were
    given as what any 4-core machine does. An external review on a 4-vCPU
    Intel Xeon Gold 5220R measured 3 to 7 tokens a second, and a first
    answer in up to about 15 minutes with the download.
  - The README (both editions), the quickstart, `docs/local-models.md`, both
    model-choice guides, the Docker Hub text and the `mirobody` skill now
    give both machines. They say the Apple answer times are on the GPU, and
    count about 0.7 GB of images (about 3 GB with the NVIDIA image) beside
    the 3.0 GB of models.
  - The setup page's tiers read "Measured on 16 GB Apple-silicon laptop GPU (Metal), 16
    GB".
  - Qwen3.8-27B is no longer said to answer better. Its figures come from
    the earlier eight-question set, and it has not been run on the
    24-question evaluation.
- **`mirobody doctor` reports what a turn would use.**
  - **Vision:** on the small local pair the vision row printed `--` and six
    vendor links, although the OCR entry reads every photo. It now reads
    `OK  (via ocr: <entry>)`.
  - **Untried keys:** a key read from `.env`, the environment or a config
    file printed `OK` before it had answered anything. It now reads
    `present (unverified)`, with a line pointing at `--probe`. A key the
    setup page saved, and a local server with no key, still read `OK`.
  - **Chat row:** it reported the first ready entry, while the agent answers
    with `DEFAULT_MODEL` when it names a ready one. With
    `DEFAULT_MODEL=keyed` it said `local`.
  - **Log noise:** once the configuration is loaded, the command lowers the
    root logger to WARNING, so library INFO lines no longer bury the table.
  - **Boot lines:** they fit the log filter's 300 characters with the
    `docker compose up -d` advice intact. A surface's line points at
    `mirobody doctor` rather than listing every key and vendor link.
- **One unit engine converts every reading, and it knows energy, pressure
  and temperature.**
  - **Before:** `translate.canonical_units` converted a device reading
    through its own tables, keyed by exact spellings. `mmol/l`, `mg/dl`,
    `lbs`, `beats/min`, `degF`, `℉`, `Cal` and `[lb_av]` matched nothing,
    and were stored unconverted, under a unit their indicator is not kept
    in. Energy, pressure and US volumes existed only there, so the MCP
    `convert_unit` refused `kcal` to `kJ` and `mmHg` to `kPa` as measuring
    different things.
  - **Now** `mirobody.units` converts, by UCUM's definitions:
    - energy (J, cal and prefixes);
    - pressure (Pa, bar, m[Hg], m[H2O], [psi] and prefixes);
    - the US customary volumes, and the US survey foot and inch;
    - °C, °F and K through Celsius, in `convert_value` and `convertible`.
      An offset is not a factor, so `scale` and `conversion_factor` keep
      them atomic.

    A shipped test holds every factor to UCUM's own table (191 units).
    Device readings convert through this engine.
  - **Measured over every indicator × 87 spellings:**
    - 188 conversions appear;
    - 16 change by at most 2 ppm (`ft` and `in` are the survey units);
    - 186 disappear. All are spellings the engine does not read as units:
      `rmssd`, `ratio`↔`%`, `Hz`, bare `psi`, bare `C` and `F` (in UCUM,
      coulomb and farad), `pao2`. Those readings are kept as given.
  - **The quality gate** converts a °F or kJ reading on a °C or kcal metric
    and flags it `unit_converted`; it reported a dimension conflict.
  - **`convert_unit`** says "same kind of quantity, no factor yet" for two
    units of one LOINC property it cannot convert.

  To tell: `convert_unit(98.6, "°F", "°C")` answers 37.0, and
  `convert_unit(1, "kcal", "kJ")` 4.184.
- **The resolver is faster, with the same answers.**
  - **Before:** the first `resolve()` re-read the bundle for a skip list
    that can never meet a posting, a 124 ms gunzip. The unit tokenizer
    tested 699 morphemes at each position.
  - **Timings:**
    - first resolve: 131.9 ms → 0.3 ms;
    - mean resolve: 109.6 → 86.4 µs on the 317 coverage terms, and 51.3 →
      39.1 µs over 30,000 terms;
    - a value through `parse_value_unit`: 952 → 25 µs.
  - **Same answers:** `resolve()`, `resolve_reading()` over eight shapes,
    `unit_variants()` and `axes_of()` are byte-identical on 66,761 terms,
    and the tokenizer on 41,307 inputs.

  The bundle build refuses a cut whose skip list names a kept code.
- **`mirobody resolve` says why a refused term has no code.** Every term
  without a code printed "not in the lexical index". That included `血脂`,
  which is in the index as a category, and `血糖(HbA1c)`, which names two
  analytes. It now prints:
  - the resolver's reason when it has one ("'血糖' gives 2339-0 and 'HbA1c'
    gives 4548-4: two analytes in one name");
  - "a category or several tests in one name" for a refused word;
  - "not in the lexical index" only for a real miss.

  The README's resolve GIFs show the new line. To tell: `mirobody resolve
  血脂`.
- **The model a turn uses is named a model, and one rule picks the
  default.**
  - The chat said "Provider 'x' not configured" and "Available providers"
    about `MODELS` entries; in this project a provider is a device. It now
    says "Model 'x' is not configured. Using the default, 'y'." and "Model
    'x' cannot be used: …".
  - The default is `DEFAULT_MODEL` when it names a ready chat entry, else
    the first ready one. The chat, `mirobody doctor`, `doctor --probe` and
    `/api/models` all use it. `/api/models` now lists it first, so the web
    client preselects it.
  - An entry declaring only `embedding: true` (no `chat: false`) is now
    built as a chat client.
  - The request field `provider` and `th_messages.provider` keep their
    names.
- **A stored flag is `high`, `low` or nothing.**
  - **Before:** `flag_text` held whatever the reader wrote: a table rule's
    `high`, a model's `normal`, or the printed `↑`, `L` or `偏高`, four
    spellings of one answer. A model's `status` was its own comparison, not
    what the report printed. On the demo check-up, MiniCPM5-2B stored the
    printed `L` on `Resting Heart Rate 57 (60-100)` as high, and `normal` on
    8 rows that printed no flag.
  - **Now** a reading stores `high` or `low`: a flag printed after the
    value first, else the row's status. A model's status is kept only when
    it is high or low and the printed value and range do not contradict it.
    A table rule's printed `正常` stores nothing.

  To tell: `4.1↑` is stored with flag `high`.
- **Uploads are routed by what they are, and a type nothing reads is refused
  at the start.**
  - **Before:**
    - the factory chose the image and PDF handlers by the declared content
      type alone, so a photo or PDF sent as `application/octet-stream` was
      "not supported";
    - a `.xls` or `.xlsb` went to the Excel handler, which reads nothing,
      and completed with no text and 0 readings;
    - the WebSocket upload, the one the web client uses, had no extension
      gate.
  - **Now:**
    - `documents.detect.kind` (name, declared type, first 64 KiB) picks the
      handler;
    - `upload_start` refuses a file outside `SUPPORTED_EXTENSIONS` before a
      session or a byte exists ("File type .xls not supported"). A
      bgzipped VCF (`.vcf.bgz`, `.bgzf`) is in that set, and is stored as
      `application/gzip`;
    - every kind takes one processing path, so progress reads "extracting
      content", "extracting abstract" and the kind's success message for
      all of them;
    - a text upload without a key is stored under
      `web_uploads/<uuid>.<ext>`, like every other upload.
- **Large uploads and long reports no longer stall the server.**
  - **Genotype export:** parsed on one worker thread, a batch at a time.
    The longest event-loop stall loading a 200,000-row export fell from
    4,721 ms to 21 ms, with identical rows stored.
  - **Table rules:** they run off the event loop, and the leftover-text
    pass does its per-row work once. A 400-row book takes 0.42 s, down from
    1.37 s, with identical output.
  - **Apple Health import:** traced peak memory on a 416,000-item export
    went from 35.3 MB to 0.2 MB, with an identical output hash.
- **Devices are pulled on their own schedule, through one bounded client.**
  - **Schedules:** Oura pulled 30 days of ten collections every hour. It now
    backfills 30 days after a link and pulls 2 days on schedule. WHOOP is
    pulled every 24 hours, and Oura every hour, by each provider's own
    declaration.
  - **Bounded retries:** a 429, a 5xx, a timeout or a dropped connection is
    retried, four attempts in all, each wait at most 60 s. A 401 or 403
    stops at once.
  - **No duplicate fetches:** WHOOP no longer fetches every record a second
    time by id.
  - **Nothing pulled that nothing decodes:** WHOOP's profile (a name and an
    email) and Oura's `session` and `sleep_time` are no longer pulled. Raw
    WHOOP rows already stored keep their plural `data_type` names.
- **`GET /api/data` reads through the shared records query.** The
  developer API's listing had its own copy of the query, and spliced the
  caller's text into `ILIKE`, so `_` or `%` listed every reading. It now
  asks `PostgresHealthQuery.records`. Its JSON is identical for the
  unfiltered and paged listings; the name filter also matches the display
  name and takes `%` literally.
- **Logs are quieter and say what they claim.**
  - SQL statement text, 71 of the 403 lines a local deployment wrote, is
    DEBUG.
  - Fewer lines: the upload socket no longer logs one line per chunk; the
    provider listing loses four INFO lines per provider; secret reads lose
    three INFO lines each; the scheduler no longer logs a DEBUG timestamp
    every minute.
  - A refused OAuth token logs at WARNING with its fingerprint in the
    message; the fingerprint passed as an extra was dropped by the filter. A
    refresh that cannot mint tokens stays at ERROR.
  - A set `ENV` now tags every line as `env`; it needed a `log_extra` no
    caller passes.
  - The boot no longer logs "start init db...", which touched no database.
  - A locale key a bundle lacks is logged once, by name.
- **CI checks log lines, import contracts and release versions.**
  - **PHI log lint:** `mirobody.testing.phi_lint` scans `documents/`,
    `engine/` and `kernel/` too, and runs in `test-build.yml`. The
    pre-commit hook, which `--no-verify` skips, was the only gate.
  - **Lint rules:** an `extra=` key passes the lint only if the runtime
    filter keeps it (`ops.LOG_FIELDS`, which gains the id, count and type
    keys the code logs on purpose). A name ending in `reason` or `type` is
    no longer safe by shape. The baseline is regenerated from 456 lines to
    80, so a log shape the pass removed cannot come back unflagged.
  - **Import contract:** the translate contract forbade
    `mirobody.translate.units`, a module that does not exist; it names
    `canonical_units`.
  - **Release versions:** `scripts/check_versions.py` fails a release cut
    whose four version files disagree: compose.yaml's image tag,
    `mirobody/__init__.py`, `server.json` and the Dockerfile default. So a
    cut cannot ship a `./deploy.sh` that pulls the previous image.
  - **Resolver overrides:** the checkout suite checks every
    `resolver_overrides.tsv` row for a malformed row, a repeated term, a
    dead target, and a row that does not make its term resolve. A stale
    path had made the old checks find no file.
- **Docs say what the code does.**
  - **`docs/provider-guide.md`:** its walkthrough of about 1,900 lines
    taught a contract the providers no longer had. Among other things, it
    showed a time that falls back to now(), a refresh failure that deletes
    the link, and a token prefix in a callback. It is now a reference of a
    few hundred lines with a regenerated coverage table.
  - **`docs/provider-setup.md` (both editions):** only Garmin pushes; WHOOP
    and Oura are pulled, and the reconnect mark is described.
  - **`docs/apple-health.md`:** a record that does not fit the model fails
    the request with a 400. The `processingInfo` it promised is not
    returned.
  - **`docs/file-processing.md`:** it describes one path for every document
    kind and the deletion as it runs.
  - **`docs/pipeline.md`:** none of `quality.overcount_suspect`, `is_echo`
    or `reconcile_unit` is called in the application; election records its
    winner in `th_day_authority`.
  - **`docs/medications.md`:** a spring-forward slot's default rule is
    `shift_forward`, which moves 02:30 to 03:30, and the golden suite counts
    77.
  - **The configuration guide:** console logs go to stderr, every handler
    filters a line, SQL is logged at DEBUG, `PG_TIMEOUT` is applied, and it
    says which files are encrypted in place.
  - **The tools package and its README** list `query_pharmacogenomics` and
    `__tools__`, and give `user_info` as it is.
  - **`docs/answers.md`** describes the model-call budget's last call, the
    window note, and the refusal by its kind (`repeated_call`).
  - **`translate/`, `collect/` and `collect/providers/`:** their READMEs and
    package docstrings name the files that exist.
- **Internal.** 30 commits change no behaviour:
  - comments and docstrings brought in line with the code;
  - one body for rules written twice (13,141 and 5,508 outputs identical
    before and after);
  - dead code removed;
  - PHI-lint escapes and named counts on closed-vocabulary fields;
  - a docs rewrap;
  - test fixes;
  - a regression fixed inside the pass before release.

  The refactors that also removed public names are in Upgrade notes.

### Fixed

- **A partial `read_file` says the document goes on.** deepagents'
  `read_file` passes a 100-line limit by default, and the window it got back
  just ended, mid-document, under a header that gave no total (`@@ lines
  101-200 @@`): small-v3 read a 7-page check-up book's lines 1-100, then
  101-200, and answered that it had no physician summary, which is on page 7
  (benchmarks/local_models, 2026-10-07). A window that stops short of the end
  now ends with `[lines 101–200 of 700 shown; the document continues: call
  read_file with offset=200 to read on]`, under `@@ lines 101-200 of 700 |
  next offset 200 @@`. The final window gets no such line (its header now
  gives the total), a read at the backend's own default is the whole document
  as before, and a negative offset reads from line 1, as deepagents already
  told the model it did (the backend had sliced from the end). To tell: read
  a long document with `read_file` and no limit; the result ends with that
  line until the last window.
- **A blood pressure printed as one pair in a table is read by the rules.**
  `translate.parse_value("123/78")` is narrative by design, so the table rules
  left `Blood Pressure | 123/78 | mmHg | 90-139/60-89` to the model, and 3 of
  4 cloud models (DeepSeek V4.1 Flash, Claude Sonnet 5.5, GPT-6 Luna) stored
  no blood pressure from a 7-page check-up book; DeepSeek also missed a clinic
  note's `BP 111/65` (benchmarks/local_models, 2026-10-07). A row named 血压,
  血壓, Blood Pressure, BP or B.P. whose value is a pair is now two readings,
  named as the journal names a pair it splits (收缩压 / 舒张压 under a Chinese
  name, else Systolic / Diastolic blood pressure; they code to 8480-6 and
  8462-4), with the printed unit or mmHg, a paired range split
  (`90-139/60-89`) or any other range on both, and the printed flag on both.
  The row counts as read, so it alone no longer sends the document to the
  model. To tell: a file with such a row stores both pressures labelled
  `rules:table@v1`. A pair outside a table, or under any other name (`20/40`,
  `1/80`), is still the model's to read.
- **One printed reading is stored once, whichever page it was read on.** The
  merge compared a model row only with the table rules' rows, and the
  dedup only name, value and date as written, so a check-up book read a page
  at a time stored its summary page's `Apolipoprotein A1 1.69 g/L↑` beside the
  table's `Apolipoprotein A1(ApoA1) 1.69`, and the same for ApoB and HBcAb
  (benchmarks/local_models small-v2, 2026-10-07). Rows with one value
  (`value_key`: the number less its flag, unit and copied range), one analyte
  (one name, the name less its bracketed abbreviation or that abbreviation
  alone, or one series by the vocabulary) and one date are now one row, and
  the row that carries the printed range and unit is the one kept; a name a
  misread character apart still counts only between the OCR's two passes.
  `EO#` and `EO%` with one value stay two. A row whose value is a unit and
  nothing else (`HGB | L`, `CREA | mmol/L`; 22 of them for that book, each a
  `unit:conflict` series in the catalogue) is not stored. Replayed on
  small-v2's stored rows for that book: 106 rows → 84, rows that are not
  printed rows 28 → 6 (findings the corpus does not list), printed ranges
  75 → 78 of 78 with the layer's tables. To tell: a book with a summary page
  stores one apolipoprotein A1 reading, with its range.
- **A flag printed after a unit or a word leaves the value.** A flag was split
  off only right after a number or a unit glued to it, so `1.69 g/L↑` and
  `0.58 g/L↓` were stored with the unit and arrow in the value and no number,
  and `阳性 偏高`, `Positive H` and `++ H` with the flag in a word result. Now
  an arrow or 偏高/偏低 comes off after anything, and `H` after a unit or a
  result word; `L` still only when the printed range says low (`1.5 L` of
  urine is litres). To tell: `1.69 g/L↑` is stored as 1.69 g/L, flag `high`.
- **A page's print date no longer dates its readings.** A row's own
  `date_time` was always honoured, and reading a book a page at a time the
  model put a page's `Printed: 2026-08-23` on two rows, filed a fortnight
  after the examination (2026-08-07). A row keeps its own date now only when
  the rows print at least two different ones (a log, a table by day);
  otherwise every row takes the document's. To tell: that book's readings
  all sit on 2026-08-07, and a weight log keeps one day per row.
- **A file named by the model keeps the upload's extension.** The model was
  asked for `Date_Content_Description.extension` and wrote what it liked:
  MiniCPM5-2B named a re-read PDF `2026-08-28_体检报告_摘要.ext` and another
  `…_摘要.txt`, and GPT-6 Luna and GPT-6.1 Sol took the name for a second file
  and tried to open it. The model now gives the name only, and the upload's
  own extension is put on it (`utils/file_types.with_extension`), on both
  naming paths. To tell: an uploaded PDF's generated name ends in `.pdf`.
- **A cut readings answer says so before its rows.** The cut was one note
  among several after the table, and MiniCPM5-2B, handed the newest 92 days
  of a March-to-August window, answered that March and April had no data;
  a raw answer cut at 50 rows per indicator said nothing but `truncated`. Both
  now open with one plain sentence (`meta.cut`): the span shown, that earlier
  data exists and is not missing, and the calls that show it (a coarser view,
  `view=stats`, or `end=` the day before). Chat and MCP read the same
  rendering; the REST envelope carries `cut`. To tell: a year of daily steps
  asked by day starts "Only part of the data is shown".

- **`view=stats` names a reading's own day.** Its `first_date` and
  `last_date` were the UTC date of the instant, so a report filed at local
  midnight in Asia/Shanghai (UTC+8) showed the day before: a ferritin of
  5 March came back as 4 March, and a model repeated it
  (benchmarks/local_models). They are now the stored local day, as the
  catalogue's are. To check: `scripts/e2e_health_data.py` asserts that stats
  and the catalogue name the same last day.
- **What the table rules leave of a report is still read as a report.**
  Since the text model is handed only what the rules did not read, a page's
  leftover could look like nothing medical on its own: MiniCPM5-2B answered
  `non_health_related` and stored none of it, six haematology rows on one
  page and 26 on another, where a "SAMPLE" banner was most of what remained
  (benchmarks/local_ocr). The request now says the text is the rest of a
  medical report, and the prompt says a printed notice (a watermark,
  "SAMPLE", "COPY", "仅供参考", a disclaimer) does not make a document
  non-health content. To check: a report stamped "仅供参考" with readings
  outside its tables keeps them.
- **A model that loops on a page stops sooner and keeps the rows it read.**
  An extraction request allowed 32,000 tokens; MiniCPM5-2B looped on a
  handwritten blood-pressure log for 13 minutes, 30,067 tokens, until its
  context was full, and the cut answer was thrown away with every row it had
  read (benchmarks/local_ocr). A request is now bounded by its text (2,048
  tokens plus 4 per character, at most 32,000), and an answer cut off at
  that bound keeps every value that closed before the cut; the repeats a
  loop wrote are dropped as duplicates. An answer that ends normally but
  does not parse is still a failed call. To check: the log says "structured
  output hit max_tokens, its complete part kept" instead of a JSON error.
- **The thyroid panel resolves as its slips print it.** `TT4` answered
  3024-7, FREE thyroxine, so a total T4 of 114.5 nmol/L would be stored as
  free T4, and `总甲状腺素(TT4)` was refused as naming two analytes; `TRAb`
  answered 63363-6, the antibody in blood from a fetus; and `TT3`, `超敏促甲状腺
  激素`, `抗TPO抗体`, `抗TG抗体`, `促甲状腺素受体抗体` and the English antibody names
  resolved to nothing. Seventeen rows in `resolver_overrides.tsv` point each
  at a key the index answers correctly (found reading the OCR benchmark's
  corpus). `Tg` (thyroglobulin) still answers triglycerides: keys are
  case-blind and TG is the far commoner reading. Readings already stored keep
  their code until `mirobody recode`. To tell: `mirobody resolve TT4` prints
  3026-2; resolver coverage is 317/317.
- **Any document-OCR model's answer is read: PaddleOCR-VL's and MinerU's
  tables too.** Each OCR pass reached the readers as the model wrote it.
  PaddleOCR-VL-1.6 and MinerU2.5 answer `Table Recognition:` in OTSL
  (`<fcel>…<nl>`), which nothing parsed: on the OCR benchmark's 26 pages
  (benchmarks/local_ocr, 303 printed rows) the table rules read none of
  PaddleOCR's rows, where its text held 300. PaddleOCR also writes units and
  flags as LaTeX (`\(\mu mol/L\)`, `6.49\(\uparrow\)`), which the unit engine
  and the value parser do not read, and its text pass repeated `未见异常` on an
  ECG page until the benchmark's 8,192-token cap; the product sent no cap, so
  a loop ran to the end of the model's context. Every answer is now cleaned
  once in `documents/ocr.py` (`clean_answer`): OTSL becomes an HTML table with
  its spans, LaTeX the characters it typesets (`μmol/L`, `×10^9/L`, `↑`), and
  a line or phrase repeated 64 times in a row one copy, with a warning that
  carries only counts. An OCR model's pass is capped at 8,192 tokens, five
  times the longest answer measured (`vision_extract(max_tokens=)`, sent
  under the name the endpoint takes, on the Anthropic backend too). GLM-OCR's
  answers hold none of this and are unchanged. To tell: with PaddleOCR-VL as
  `local-ocr`, a scanned report's stored text holds `<table>` and `μmol/L`,
  not `<fcel>` or `\mu`. `docker/local-models.ini` gains a `paddleocr-vl`
  section; the default reader is still `glm-ocr`.
- **The table rules read an OCR model's grid, not only the printed one.** An
  OCR model does not return the table a report prints. On the same benchmark
  PaddleOCR-VL returned a whole page as one grid: a page's first rows (its
  panel's header on the page before) above the next panel's header, a header
  split over two rows (`血常规 | 英文名称 | 化验结果 | 参考值`, then `检查项目`),
  four header words in one cell, and rows whose empty cells moved (`ALT | 23
  | | U/L | 7~40 | 02 |` under `… | Methodology | Status | Unit | Normal
  Range | Lab`, read as a unit under `Status` and the lab code `02` as the
  range). GLM-OCR and MinerU moved empty cells the same way, and all three
  read a US lab's `In Range | Out of Range` columns as no header. Now cell
  spans keep their columns; a row whose cells contradict their columns is
  laid again by content, in order, and read only when one layout fits best;
  a split header is joined; rows above a table's first header borrow it; a
  page with no header at all is typed by its cells when one column holds
  results, one ranges, and the results sit on their ranges' scale (two
  result columns, this result and the last, still go to the model); a result
  cell that holds its range and unit (`2.873 (0.270 - 4.200)&mIU/L`) is split;
  `Out of Range` is the result column a row's empty `In Range` points to; a
  `±` between a range and a unit is a misread `&`; and `采样日期`, `检查日期`
  and their kin are paperwork. A range under the unit header beside an empty
  range cell, which the previous entry left to the model, is now read in its
  place. Rules-only, all three models, with no row stored that is not a
  printed reading: GLM-OCR 162 → 204 rows (unit and range right 156 → 198),
  PaddleOCR-VL 0 → 276 (149 with the benchmark's own OTSL conversion; unit
  and range right 106 → 262), MinerU 0 → 196 (139); table rows left unread
  69 / 185 / 84 → 26 / 52 / 26; pages read with no model 1 / 0 / 2 → 10 /
  10 / 10. To tell: a check-up page printed `Test Item | Measurement |
  Methodology | Status | Unit | Normal Range | Lab` stores ALT with U/L and
  7–40, labelled `rules:table@v1`.
- **The text model is handed what the rules did not read, not a copy of
  it.** A row the rules read left the model's text only when every number in
  it was a read value under its own name, and an OCR's text pass prints each
  row again with what that test misses: a lab code on every row (`02`), the
  row number, the abbreviation in the name's place (`WBC 6.27 3.50-9.50`), a
  column on its own (`5.73↑`), a previous result. On the benchmark those
  copies were most of the text the 2B model got on pages the rules had read
  whole, so it read them again, and its readings of them are where the end-
  to-end errors came from. A line that only repeats a row the rules read, a
  code or row-number column, a previous-result column, a patient-details row
  and a table left with only its header now stay out of the model's text; a
  line holding anything else (`血糖 4.57 mmol/L` beside a read `尿素 4.57`)
  stays in. Text left for the model: GLM-OCR 15,747 → 5,542 characters,
  PaddleOCR-VL 22,053 → 5,374, MinerU 17,686 → 9,105; every printed row the
  rules leave that was in the model's text before is in it still. To tell: a
  page whose rows the rules read whole stores them labelled `rules:table@v1`,
  and its `indicators read:` log line says `unread_row_count=0`.
- **One printed row read by the rules and by the model is stored once.** The
  merge dropped a model row only under the rule row's name or a name a
  misread character apart, so the small-model eval stored `血红蛋白（HGB） 153`
  (rules) and `血红蛋白 153` (model). `same_reading` now also folds two names
  the vocabulary files under one series (`translate.code` on the name alone:
  `血红蛋白`, `血红蛋白（HGB）`, `HGB`, `Hemoglobin`), and compares values less
  a flag and less a range the model copied with them. Two analytes with one
  value (`EO#` and `EO%`, both 0.6) stay two readings. Replayed on the OCR
  benchmark's stored model answers, printed rows stored twice: GLM-OCR 7 → 2,
  PaddleOCR-VL 3 → 1, MinerU 9 → 1; what is left is not one analyte by the
  vocabulary (`TT4` resolves to free thyroxine, `抗TPO抗体` to nothing, and one
  model row named `间接胆红素` plain `胆红素`). To tell: a report with
  `血红蛋白（HGB） 153` in a table stores one hemoglobin reading.
- **A document with no date is not filed under the prompt's example date.**
  The extraction prompt's worked example said `"date_time": "2024-10-30
  00:00:00"`, and MiniCPM5-2B copied it onto documents that print no date of
  their own: on the evaluation's record (benchmarks/local_models, qa3) a few
  readings were filed under 30 October 2024. The example now describes the
  field instead of giving a date, so a copied value does not parse and the
  file goes under the upload time with the Data page's "which date?". The
  journal's worked examples state two times too; a `when` equal to one of
  them is ignored the same way. To check: no `YYYY-MM-DD` appears in the
  extraction prompt; an undated report asks which date it is.
- **A range printed `120--200` is 120 to 200, and `6.49↑` keeps its
  number.** Two readings came out wrong whatever model read the page, found
  by the OCR benchmark (benchmarks/local_ocr):
  - the range reader took the second dash of a doubled dash as a minus sign,
    so `35.0--45.0`, the way check-up books print a range, was stored as
    -45.0 to 35.0; a doubled dash is now one separator (`-3--3` stays -3 to
    3);
  - a value the model returned with the report's flag still on it (`6.49↑`,
    `5.6 H`) was stored as text with no number, so it never charted and
    never compared with its range: every one of GLM-OCR's 16 value errors
    end to end. The model path now moves a printed flag out of the value
    the way the table rules do, `L` read as litres unless the range says
    low, and keeps the printed flag over the model's `status`.
  To check: `mirobody.translate.parse_range("35.0--45.0")` is `(35.0, 45.0)`;
  a report whose result column prints `6.49↑` stores 6.49 with the flag `high`.
- **Long reports, clinic notes and home logs give their readings.** Three
  shapes of document came back with none:
  - a multi-page report sent to a small model in one request: MiniCPM5-2B
    read the 7-page check-up book of the evaluation (78 printed rows) as
    its header and `"indicators": []`. Text over 3,000 characters with page
    headers is now read a page at a time, two pages at once, and the pages'
    rows are joined: 78 of 78 on the same book;
  - an outpatient note with its vitals in the text (T 36.6℃, BP 111/65, 体重
    84.9kg): the prompt allowed only examination reports and device data.
    Clinical notes and self-measurement logs are now health content, and the
    values they state are readings: 10 rows from that note;
  - a log of twelve morning weights: the extraction had one date per
    document, so twelve weights could only be twelve readings of one day,
    and two equal weights were deduplicated into one. A row now carries the
    date it prints (`date_time`), the reading is filed under it, the same
    value on two mornings is two readings, and a log with no date of its own
    takes its latest row's: 12 rows on 12 mornings.
  Measured with the product's own request on MiniCPM5-2B
  (benchmarks/local_models, seed 7). To check: upload a photo of a weight
  log; the Data page lists one reading per row, each on its own day.
- **A keyword finds a reading whatever its unit and however it is spelled.**
  On the 1.5.4 local-model evaluation, `query_health_indicators(keywords=
  ["triglycerides"])` left out a triglyceride printed as `甘油三酯（TG）` in
  mmol/L, whichever model asked. Two tiers missed it. The lexical one compared
  the word with its plural `s` against `Triglyceride [Moles/volume] …`, and
  "triglyceride" found it. The code one compared codes: the word resolves to
  2571-8 (mass) and the reading was coded 14927-8 (moles). Words are now
  plural-folded on both sides (`lexical.fold_plural`: `-s`, `-ies`, `-sses`,
  by suffix), and the code tier matches the series the code names
  (`translate.series_of`), which holds mass and moles, with or without a
  method, together. "creatinines", "ferritins", "weights" and "LDLs" missed
  the same way and now find their readings. To tell: with a triglyceride
  stored in mmol/L, `keywords=["triglycerides"]` and `["TG"]` both return it.
- **`FER` is ferritin, and `haemoglobin` is hemoglobin.** A lab slip's `FER
  42.3 ng/mL` was coded 2498-4, Iron: LOINC's French translations name iron
  `Fer`, and the index folds case. A ferritin question then saw July's
  reading and not March's; DeepSeek V4.1 Flash found March only by searching
  the report text. The British `haemoglobin` answered 4548-4, Hemoglobin A1c,
  as `血红蛋白` once did. Both now answer what their spelled-out names answer
  (20567-4 and 718-7), through two rows in `resolver_overrides.tsv`; a French
  report's bare `Fer` now answers ferritin too. Readings already stored keep
  their code until `mirobody recode` runs. To tell: `mirobody resolve FER`
  prints a Ferritin code; resolver coverage is 317/317.
- **The table rules read the headers most reports print.** Their vocabulary
  lacked `检测结果`, `化验结果`, `报告结果`, `本次结果`, `数值`, `测量值`, `检查名称`,
  `测定项目`, `Test Item`, `Tests`, `Items`, `Measured`, `REF.RANGE`,
  `参考值(范围)`, `正常参考值` and every Traditional header, and took `Measurement`
  for the name column. On the local-model evaluation's corpus (seed 7) the
  rules read 21 of its 70 documents; the other lab tables went to the text
  model, which a 2B model reads less exactly. Those words are now in
  the vocabulary; headers, patient labels and date labels are compared with
  Traditional folded to Simplified; `Measurement` is the result column beside
  a name word and the name column without one; and a name or value column is
  kept only when the cells under it agree, so a header word over the wrong
  cells reads nothing. Flag columns headed `标记`, `提示信息`, `判断`, `Status`
  or `Abnormal` keep their printed flag, a flag after a glued unit
  (`50.5% H`) comes off the value, a unit after `&` is the unit even when it
  starts with a digit (`125-350&10^9/L`), and four row kinds the wider reach
  met are not stored: the report's `异常项目数`, the patient's `Name` inside
  the table, `未做`, and a range under the unit header. Same corpus: 57 of 70
  documents read (Traditional 4 of 4, English 9 of 10), 2,186 rows with units
  1,696 of 1,697 and ranges 2,118 of 2,118, no row stored that is not a
  printed reading, and the readings read before unchanged but two flags the
  `标记` column now keeps. To tell: upload a slip headed `检查名称 | 化验结果 |
  参考值(范围)`; its readings are labelled `rules:table@v1`.
- **The table rules keep a table's unit and range, and store no signer line.**
  On the local-model evaluation (benchmarks/local_models, seed 7), the rules
  read `单位(Unit)`, `正常范围值`, a slip's bare `参考`, a blank header over the
  ranges and ranges printed under `结果提示` as no column, so a book's readings
  were stored with no unit and no range: hemoglobin 140 was `needs-input,
  unit:missing` and uncoded, and a query by its code missed it. A photo's OCR
  put the signer line `检查者：…` inside the result table and it was stored as
  a reading: the patient and paperwork labels matched only a cell that held
  the label alone, and the name after it passed as a result word. Those
  headers are now in the vocabulary; a column under a blank header, or under a
  flag word, is typed by its cells (ranges, or units); a unit printed after
  the range (`<7.00&ng/mL`) is the unit; a label is recognized with its value
  in the same cell; and a word with a colon, a unit alone in the value cell
  (`MCV | fl`) and a panel's `是否异常 | 是` go to the model instead. On the
  21 corpus documents the rules read, rebuilt from the generator's own HTML:
  units 54 → 883 of 883 printed, ranges 54 → 1,005 of 1,005, rows stored that
  are not printed readings 18 → 0, readings coded 573 → 807; the same 21
  documents are read, with the same dates. To tell: upload a report whose
  header is `检测项目 | 测定值 | | 单位(Unit)`; hemoglobin is stored with g/L
  and its range, and coded 718-7.
- **OpenAI models can read uploads and the journal.** With GPT-6 Luna,
  GPT-6 Sol, GPT-6.1 Sol or GPT-5.6 Terra as the utility model (through
  OpenRouter, 2026-10-06), indicator extraction and the journal's sentence
  reader got HTTP 400 on every call: OpenAI's json_schema refuses an object
  that is not closed with `additionalProperties: false` or that leaves a
  property out of `required`, so no upload was read and no sentence was
  journaled. Gemini and DeepSeek accept such schemas, which is how it went
  unnoticed. Every json_schema Mirobody sends is now closed and lists every
  property; a field a document does not show comes back as an empty string,
  which every reader already treats as absent. GPT-6 Luna, GPT-6 Sol and
  GPT-5.6 Terra then read all five rows of the demo lipid CSV; Gemini 3.8
  Flash and DeepSeek V4.1 Flash still pass. The unused
  `PROMPT_EXTRACT_INDICATORS` constant is gone. To check: set
  `OPENROUTER_UTILS_MODEL=openai/gpt-6-luna` and upload
  `demo/upload/you_lipid_panel_2026-08.csv`; five readings are filed.
- **Asking for a view before naming an indicator gets the catalogue, not a
  refusal.** `query_health_indicators(view="latest")` with no `keywords` or
  `indicators` was refused ("the catalogue has one shape"). Small local
  models open that way: MiniCPM5-2B 3 times and MiniCPM5-1B 7 times in the
  2026-10-06 evaluation, then they repeated the refused call until the harness
  stopped it, 6 times, each a model turn. Now any view with nothing selected
  answers with the catalogue and a note that the view was not applied and
  which call to make next, over MCP and in chat alike. To check:
  `query_health_indicators(view="latest")` lists what the person has, with
  `view=latest was not applied` in its notes.
- **A day view over a whole record no longer floods the model's context.**
  `view="day"` with no dates returned every day on file: MiniCPM5-2B got
  13,930 and then 33,657 characters, and paged the second from a file until
  its context overflowed. Minute to month views now keep the newest 92 points
  per indicator (`query.BUCKET_CAP`, the longest three months), cut in SQL,
  marked `truncated`, with a note naming the dates that came back and the
  coarser view that covers more. A year of the demo's daily steps renders in
  3,622 characters instead of 12,346. Day, week and month answers also say
  that each day counts once (its elected value, else its last reading), so a
  month's `avg` that differs from `view="stats"` over the same month has a
  stated reason. To check: `query_health_indicators(keywords=["steps"],
  view="day")` on the demo account answers 92 rows marked `truncated`,
  ending on the last day on file.
- **A chart with a stray brace is drawn, or says it could not be.** The
  answer's charts are JSON the model writes by hand in a ```` ```vis-chart ````
  block. One `}` too many (MiniCPM5-2B on a steps chart, 2026-10-06) and the
  web client drew nothing, with no sign a chart was missing; nothing on the
  server checks the block, and it reaches the browser as it streams, so the
  browser is where it is read. Once the block's closing fence has arrived, the
  client now mends structural slips (extra or missing closing brackets, a
  trailing comma, the JSON fenced a second time inside the block) without
  touching a value, and a block it still cannot draw shows "This chart could
  not be drawn" with its data one click away. A doubled fence no longer turns
  the rest of the answer into a code block. `frontend/` carries it
  (mirobody-web 08df217). To check: an answer containing a vis-chart block whose JSON
  ends in `}}` draws the chart.
- **The journal reads a sentence on a small local model.** Under the JSON
  schema the journal asks for, MiniCPM5-2B answered `{"entries": []}` for
  "Been leg cramps for 5 days.", and the evaluation's 15 diary sentences
  became 1 entry of 31 (benchmarks/local_models, seed 7); every sentence was
  kept only as a note. Unconstrained, the model found the entries, but it
  started its answer by echoing the schema. The request now shows two worked
  answers first (a symptom with a time, a temperature, someone else's cough,
  a negation, a meal), and MiniCPM5-2B answers each test sentence in 1-4 s
  in the writer's language. DeepSeek V4.1 Flash went from 6 to 8 of 8 test
  sentences right on the same change and Gemini 3.8 Flash stayed at 8.
  Rows carry `llm:journal-sentence@v3`. A measurement whose value does not
  start with its number (`"收缩压 123"`, the name inside the value) is
  reported as having no value instead of stored as an uncoded reading. To
  check: on the local small size, type "Been leg cramps for 5 days." in the
  journal; it is a symptom, not a note.
- **A report date printed as 2026年05月01日 is the report's date.** The
  date reader knew `2026-05-01` and `2026/05/01` only, so a date the model
  copied as printed (年月日, dots: `2024.05.10`, or eight digits as an app
  screenshot prints it: `20260418`) counted as no date and the
  readings went under the upload day, with the Data page asking which date.
  Small local models copy the printed form; MiniCPM5-2B did on an XLSX lab
  slip. The warning for a date it still cannot read logs the date's length,
  not the date. To check: upload a report whose date reads 2024年05月10日;
  its readings are filed on May 10.
- **Quoted genotype rows without their header no longer reach a model.**
  MyHeritage and FamilyTreeDNA quote every field (`"rs4477212","1","82154","AA"`).
  The check for header-stripped genotype rows took quotes off only the ends of a
  line, so such a file read as a spreadsheet: a chat upload was classed `csv`, the
  upload path did not claim it, and its rows went to document extraction and its
  model. Quotes inside a row are now dropped too, and both vendors' shapes are
  pinned in `benchmarks/genomics`. Ordinary quoted lab tables still read as
  spreadsheets. To tell: such a file is refused as a genotype export.
- **Device setup on Docker works as the guide says.** `docs/provider-setup.md` told
  Docker users to edit `config.devices.yaml`, which the image carries its own copy
  of, so a credential put there was never read. The guide now says to put the
  blocks in `config.localdb.yaml` next to `compose.yaml` and run `./deploy.sh`,
  which mounts it. Its verify command (`jq '.data[].slug'`) failed on the real
  response, which nests the list under `providers`, and it said to restart, which
  keeps the old mounts. Both editions are fixed. To tell: the guide's steps, run
  on a fresh clone, print `"theta_oura"`.
- **The README's badges render on GitHub.** Docker Hub, Downloads and GitHub
  stars showed as broken images, and PyPI did at other times. GitHub serves
  README images through its proxy, camo, which gives up at about 4.5 s. A
  cold fetch through it of shields.io's live badges (PyPI version, Docker
  version, pepy downloads, stars) answered 504 after 4.5 s every time on
  2026-10-01, while badgen and pepy's own badge answered 200 in 0.6–1.0 s.
  Both editions now use badgen and pepy for the live values. Docker Hub
  becomes a static badge naming the image, since it only repeated the PyPI
  version. To tell: the five badges at the top of the README all render.
- **The Data page lists the devices you configured.** With Oura, WHOOP or
  Garmin credentials set, `/api/v1/pulse/providers` answered with the
  device, but the "connect a source" tab said there was nothing to connect.
  Its list was fetched only by the component that renders it, and that
  component was shown only once the list was non-empty, so the request was
  never made. The page now asks for the list itself, and shows a loading
  skeleton until the answer arrives (mirobody-web 61f102e). To tell: set
  `OURA_CLIENT_ID` and `OURA_CLIENT_SECRET` in the config overlay, restart,
  and open Data › connect a source; the Oura row is there.
- **The page no longer fetches provider logos from Theta's servers.** Once a
  device was listed, its row loaded its logo from `static.thetahealth.ai`, so
  a self-hosted page contacted a server outside the deployment. The README's
  privacy line ("nothing leaves your machine except calls to the model you
  chose, and to a device vendor once you link one") did not hold. The web
  client now ships the built-in providers' logos, inlined into the bundle;
  the API's `logo` field is unchanged for other clients. `docs/provider-guide.md`
  had told plugin authors to host their logo on that CDN, and now says the
  field is optional and loaded from wherever it points. To tell: on the tab
  above, every request goes to the stack itself.
- **An upload made after the server restarted is no longer lost.** In a page
  opened before a restart (the README's own order: open the page, add the
  key, `docker compose up -d`), the first file sat at "uploading" forever and
  never reached the server: the page sent it while its socket was still
  connecting and dropped it with a console line. Reproduced 2 of 4 times. The
  upload now waits for the socket to open (10 s), fails the row with a
  message when it cannot, and a tab that is not the leader asks the leader to
  connect (mirobody-web c143e8f). To tell: with the Data page open, restart
  the `mirobody` container and upload; the file is processed.
- **Codex lists and calls the MCP tools.** `/mcp` answered a JSON-RPC
  notification with 200 and a JSON `""` body; Streamable HTTP requires 202
  and no body, and Codex's client re-initialized three times and never
  listed a tool. Every notification now gets 202; any other than
  `notifications/initialized` used to get a "method not found" error.
- **A personal MCP link and a chat share id stay out of the log.** Every
  request line logged its path, and for `/mcp/<secret>` and `/api/share/<id>`
  the path is the credential. That segment is now a digest (`/mcp/~1a2b3c4d`),
  the same for every request of one link. To tell:
  `docker compose logs mirobody | grep '/mcp/'` shows no link.
- **The image run alone says why it cannot start.** `docker run` with no
  Postgres beside it waited on a TCP connect to config.yaml's placeholder
  host with no timeout, logged nothing and stayed `health: starting`. It now
  stops after 10 s, naming the address and `./deploy.sh`.
- **The "no model key" line names the command that works.** It said "and
  restart", and `docker compose restart` keeps the old environment, so the
  key just added was never read. It says `docker compose up -d`.
- **`deploy.sh` stops before Docker does, and says why.** A port another
  program held ended the run in Docker's words ("port is already
  allocated"); a second checkout under the same folder name took over the
  first stack's containers and its database volume without a word. Both
  ports are now checked before anything is pulled; each taken one is named
  with the variable to set and a port nothing listens on (18070 and 18072
  when the defaults are taken), and a Compose project name another checkout
  already runs is refused, naming the folder.
- **A genotype file dropped on the Files tab goes to the Genomics tab.**
  There it is checked as one and replacing the active set is confirmed; on
  Files it skipped both, and a VCF was refused as a type the tab does not
  take. The Files hint no longer lists "genetic raw data (txt)".
- **Quieter, truer boot and copy.** Garmin and Whoop without credentials log
  "not configured" at INFO rather than "Failed to create provider" at
  WARNING; the upload-timeout line lost its emoji; `mirobody doctor` prints
  no JSON line above its table. In the page: the tour no longer promises six
  steps over a counter of seven, the medications hint says Data › Records
  like the tab, a VCF's source reads "VCF file" instead of `generic_vcf`, the
  declared build reads 未经核实, and Escape closes the model menu.
- **Docker Hub page synchronization uses the metadata write endpoint.** The
  first sync authenticated but its PATCH to the namespace read endpoint
  returned 403. It now uses the repository write path and current token API;
  `page_only=true` retries metadata without rebuilding an image.
- **Image builds check the installed package before publishing.** Both
  architectures import `mirobody.resolve`, read `BUNDLE_VERSION` and resolve
  hemoglobin outside the source directory, so a stale version stub fails the
  build instead of reaching Docker Hub.
- **A Docker Hub metadata permission error no longer hides a successful image
  publish.** Normal releases warn after the image is available; a strict
  `page_only=true` retry still fails until `DOCKERHUB_TOKEN` has repository
  admin metadata permission.
- **The release workflow uses the supported GitHub Release action runtime.**
  `softprops/action-gh-release@v1` was obsolete and triggered actionlint's
  runtime warning; it now uses the current Node 24-compatible `v3` line.
- **Category words no longer select a specific LOINC assay.** `免疫`, `stool`,
  `重金属`, `heavy metals`, `激素` and `enzymes` now return an explicit
  unresolved result; each names a category or specimen rather than one
  observation. The public skill reference and its shipped regression module
  carry the same rule.
- **The skills evidence module is present in release artifacts.** Wheels now
  include `mirobody/tests/test_skills.py` while checkout-only test modules stay
  out of the install.
- **An erased reading stays erased.** Erasing by document, by name or
  everything removed the readings from the observation model but left their
  1.4 copies in `th_series_data_retired_15`, and the next `mirobody
  migrate-observations` wrote them back. The same erase now marks those
  copies deleted, a moved row is never read again, and merging two accounts
  moves the losing account's unmigrated rows to the one that stays.
- **A reply with no answer text no longer ends the turn empty.** The agent
  asks once more when a reply has neither text nor a tool call; when the
  second is empty too, the turn ends with the "no answer" line and
  `finish_reason=empty`. The request for the answer is not kept in the
  conversation.
- **A model that runs out of calls stops gracefully.** The recursion limit was
  six times the model-call budget for a six-node loop, so any further hook
  turned the budget's graceful stop into `GraphRecursionError` (a model
  repeating one refused call hit it at call 48). Unset, it is now read off
  the built graph; `RECURSION_LIMIT` still overrides.
- **A local model server gets no OpenAI key.** An entry with a `base_url`
  and no `api_key` fell back to `OPENAI_API_KEY`: without one the agent
  loaded no model, and with one it sent that key to the local server.
- **A model that cannot see is not sent images.** A text-only local model
  (MiniCPM5-2B) failed the turn on an attached photo ("image input is not
  supported"). Whether a local model can see is now asked of its server
  (llama.cpp `/props`, without loading anything; Ollama `/api/show`); one that
  cannot gets the photo's OCR text, told that it is only printed text, so a
  meal photo gets "describe it" instead of a guess. An image already in the
  conversation, from before a switch to such a model, is replaced by a line
  saying one was there.
- **The chat's model menu names the model.** A local deployment showed
  `local` where it runs `minicpm5-2b`; `/api/models?labels=1` gives each
  entry's model, and the bare list is unchanged for other clients.
- **Answers come in the question's language.** The prompt names it when the
  question is mostly in it (Chinese, Traditional Chinese, Japanese, Korean,
  Russian; test names such as LDL or HbA1c do not count); a local model
  answered Chinese questions in English. One Chinese term in an English
  question leaves the answer in English.
- **A turn that uses up its model calls still answers.**
  `ModelCallLimitMiddleware(exit_behavior="end")` stopped a run before the
  call past the budget. A model that called a tool on every step never
  wrote an answer: the turn stored "Model call limits exceeded" and showed
  the empty-turn line. Before the last allowed call, the harness now adds
  one instruction (answer from the tool results, and say what could not be
  looked up). It makes that call with tool calls switched off. The tools
  stay declared, so a reasoning model's earlier thinking stays valid. A
  model that ignores the switch is still stopped by the limit.
- **A question asked while the local model loads is answered at once.**
  After the setup page chose a local model, it reported ready while
  llama.cpp was still downloading. A question asked meanwhile waited in
  silence for the download and load: 14 minutes on a 4-core CPU in the
  2026-10-07 review. When a turn's entry is local and the router reports it
  `loading`, the turn now answers at once, in the asker's language: "The
  local model is still loading (the first start downloads it). Please ask
  again in a few minutes."
- **A turn's time zone, a failed turn and a turn's title read right.**
  - **Time zone.** A turn whose zone was `GMT+8`, `UTC+8`, `+08:00`, `CST`
    or `Etc/Unknown` failed every turn of that user with "The system prompt
    could not be rendered". The agent now reads the zone with the kernel's
    resolver, the one the record tools use. An offset is kept, spelled
    `UTC+08:00`, and renders the prompt's "now". A name it cannot read falls
    back to `DEFAULT_TIMEZONE`, else UTC. To tell: with `UTC+8` stored, the
    prompt's day and the readings tool's day agree.
  - **Failed turn.** An unrenderable template reached the client as
    "internal error (TypeError)", and the malformed-call give-up as
    "internal error (RuntimeError)". They now say what failed: "The system
    prompt could not be rendered (TypeError); check PROMPTS in the
    configuration.", and "The model kept sending tool calls that were not
    valid JSON after N repair attempts. Please retry, or choose another
    model."
  - **Questions to the user.** A turn that ends on `ask_user` is no longer
    shown the "no answer" line, nor stored as `finish_reason=empty`.
  - **Title.** A conversation's fallback title no longer starts "User: ".
- **"Not today" is not an answer of "today".** The upload-date question read
  any reply holding a keep-word as "the upload day". So "不是今天，是上周三"
  and "not today" filed the readings under the one date the person had just
  rejected. A keep-word after a negation (不是, 不按, 不要, 别按, 并非, not,
  n't) no longer counts. A month-day in the reply files under that day, and
  with none the model asks again.
- **Concurrent first turns share one conversation memory.** Turns that
  arrived together each built a checkpointer pool. A turn that arrived
  during a failing setup took a saver whose pool the failure then closed,
  so both turns ran without memory. Start-up is now serialised, and a saver
  is published only once its tables exist.
- **The chat's files list, read and grep as the model is told.**
  - **Same-named files.** The older of two same-named files was listed as
    `lab_report.pdf__thf_<key8>`, a name with no suffix the read path
    knows. It was sent as raw bytes, which qwen and DeepSeek answer with a
    400. It is now `lab_report-<key8>.pdf` and read as a document.
  - **Grep.** It compiled its pattern as a regular expression, while
    deepagents tells the model the pattern is literal. "LDL-C (mg/dL)"
    matched nothing, and "a|b" matched every line with either letter. A grep
    that matched the health profile raised `KeyError`. Grep is now literal
    and honours `max_count`.
  - **Reading past the end.** A read past the last line said "File exists
    but has empty contents". It now answers "Line offset N exceeds file
    length (M lines)".
  - **Files filed by a care-circle member.** A file a member filed into
    someone's record is now in that record's `/uploads/` and `/library/`,
    the turn's own attachment included.
- **A dated readings answer says when readings fall outside its window.** A
  call with a start or an end read only that window, and said nothing of
  the series' other readings. "How has my cholesterol moved?" was answered
  from 2 of 3 readings. The chat and MCP tools now add one note: "this
  window (…) leaves out readings of <indicator> (from …, until …); call
  again with a wider start or end to include them". The REST route, which
  shows no notes, skips the extra catalogue read.
- **The latest value is the newest day's.** `latest()` ranked an elected
  reading from an older day above today's, so the tool's latest value
  disagreed with `stats().last` for the same window. It now takes the newest
  day first, and election decides only within it.
- **A readings or medications call reads its dates and zone right.**
  - **Impossible dates.** "2025-06-31" passed the date check. The readings
    tool then ended its window at now, and the medications tool failed as
    bad arguments. It is now refused as "not a calendar date".
  - **Reversed range.** A start after the end was moved to a day nobody
    asked about. The pair is now swapped, and the note says "start and end
    swapped".
  - **Offset zones.** A person whose zone is stored as `UTC+08:00` (the
    spelling the observation writer uses for an offset-only source) had day
    bounds, local dates and windows cut at UTC, and a medications call
    failed. One resolver now reads such an offset everywhere. An empty zone
    is UTC in medications too; it raised.
- **Medication answers match the plan.**
  - **Schedule text.** "Once daily" showed the model "500 mg 0x/day", and a
    weekly plan lost its clock times ("wd1,4"). They now read "500 mg
    1x/day" and "21:00 wd1,4".
  - **Today's plan.** It showed a slot's oldest answer, while adherence
    counted the latest: a dose skipped at 08:05 and taken at 09:00 read
    "skipped".
  - **Stopped plans.** A plan stopped after its end date reported a course
    running to the stop date, and appeared in windows that held none of its
    doses. It now ends on the earlier of the two dates.
  - **Slot names.** Adding an as-needed dose renamed every slot key of a
    plan's daily dose. Two plans due together came out in an order that
    changed between runs.
  - **Truncation.** An answer of exactly 200 rows was flagged partial; only
    more than 200 is.

  Doses recorded under the old `day#0` name are renamed once at boot to the
  name their plan now projects, so they still answer their slot. Read as
  missed, such a day counted the dose as an extra: 0% adherence over the
  plan's whole history. To tell: the boot logs "dose events realigned to
  their plan's slot names: count=N".
- **A genotype row says which allele a homozygous call carries.**
  - `query_genetic_data` rendered the stored `homozygous`, and its columns
    show neither `ref` nor `alt`. So a small local model read VKORC1
    rs9923231 TT as homozygous reference. Each row's `zygosity` is now
    derived from its call: `homozygous_ref`, `heterozygous`,
    `homozygous_alt`, `hemizygous_ref` or `hemizygous_alt`. The stored
    column is unchanged.
  - A call carrying only a placeholder `build` rendered its profile row
    under the variant columns, "(no rows)" above "rows=1". It now renders
    the profile.
  - The pharmacogenomics note names the normalizer version, as the
    genetics note does.
  - In the FHIR variant export, a homozygous or hemizygous alternate call
    carries its allelic state (LOINC 53034-5). A reference call, exported
    as Absent, carries none.
- **Blocked category words stay blocked inside a longer name.** A term
  whose override is `!unresolved` was refused only as written. The stems
  derived from a longer name reached some narrow assay:
  - `Stool OB` answered 102489-2, a budgerigar-droppings IgE;
  - `电解质计数` answered an electrolytes panel;
  - `流感 FLU` answered an influenza assay;
  - `Serum lipid panel` answered the code the block refuses.

  Stems, trailing tokens and a parenthetical's measure stem of a blocked
  term are now refused too. On 66,761 terms, 192 answers are withdrawn and
  none changes code; coverage stays 317/317. To tell:
  `resolve("Stool OB").resolved` is False.
- **The unit gate admits the units LOINC declares, and the evidence says
  what corroborated a code.**
  - **Declared units.** `resolve_reading("BMI", "24", "kg/m2")` was refused.
    1,247 codes were refused one of their own example units. kg/m2 on BMI,
    and the urine ratios' mg/mmol, umol/g, mmol/g and nmol/mg, are now
    admitted. 1,087 remain, held as a ceiling by a test. `%` on FEV1/FVC
    and FEV1 measured/predicted stays refused, because the alias index
    sends `FEV1` and `FEV1/FVC` to the predicted ratio 19925-7
    (`docs/roadmap.md`).
  - **Evidence and axes.** `空腹血糖(GLU)` answered with no evidence and no
    axes, where `空腹血糖` gave `("name",)` and its axes. 458 answers gain
    them.
  - **Scale.** A negative result (`-2.5`, a base excess) was read as prose
    and put no scale constraint on its reading, and prose (`见报告`) counted
    as scale evidence. Both are fixed; 12 readings change. A signed whole
    number alone (`+1`, a dipstick grade) is still no scale evidence, so
    `尿蛋白 +1` keeps its presence code 2887-8.

  No `resolve()` code changes. To tell: the BMI reading answers 39156-5
 .
- **A printed unit that does not normalize picks no code variant.** `空腹血糖
  6.1 mmol/l(空腹)`, whose unit does not normalize, was coded to the name's
  default 1558-6 (mass). It joined the mg/dL series with no canonical
  value. It now needs input, with the reason `unit:unrecognized`, and its
  decision id takes the printed unit's folded key. Ids for readings whose
  unit normalized, or that had none, are unchanged, so `mirobody recode`
  rewrites only those codings.
- **寸 and 尺 are not centimetre and foot, and a 24-hour excretion is not a
  concentration.**
  - `寸` (1/30 m) was a morpheme of `cm`, and `尺` (1/3 m) an alias of the
    foot. Both now normalize to nothing, which the gate reports as an
    unrecognized unit.
  - `mEq/24h` and `mEq/kg` were spellings of `meq/L`, so
    `resolve_reading("sodium", "150", "mEq/24h")` answered serum sodium
    2951-2. They now normalize to `meq/(24.h)` and `meq/kg`, and that
    reading is refused, because the unit fits sodium only in stool or urine
   .
- **A zone is stored only when it is one, and a settings save writes what
  was sent.**
  - The web client sends only the changed field, and `PUT
    /api/user/settings` filled the rest with defaults. So saving a birth
    date reset the gender to "other", and saving a time zone reset the
    language to English. Only sent fields are written now.
  - A zone was stored as sent: by PUT and POST, and by the `X-Timezone`
    header on any signed-in request. An unknown one was later read as UTC
    wherever a day was cut. A zone `translate.zone_for` cannot place now
    answers `code` 400 "That is not a time zone. Use an IANA name, such as
    Europe/Paris." and writes nothing. In the header, it leaves the stored
    zone as it was.
- **Shared records carry their gender, blood type and age.** The record
  switcher (`/api/beneficiary-users`) answered `None` for all three on
  every shared record since the care-circle rewrite; they are now filled.
  One parser reads the birth column. A birth written with a time after the
  date now has an age in the switcher, and one written with slashes has an
  age in the profile and the chat's context.
- **A record id is read as a number.** Twelve routes resolve
  `target_user_id`: genomics, indicators, medications, journal, files and
  providers. Eleven of them passed it on as sent once the grant check had
  passed, and that check compares ids as numbers. So a write for "07", "08"
  or " 8 " was filed under that string, a record nobody reads. Every route
  now runs on the canonical id.
- **Sharing a conversation again works, and a history outage says so.** A
  stopped share keeps its row, and `session_id` is unique. So sharing the
  same conversation again failed for good; it now gets a fresh link. A
  failed history read returned an empty list, so an outage read as "no
  conversations". It now answers a sentence.
- **Sign-in reads a credential that is not text.** `{"email": 7}` raised and
  became a 500. It is now a refusal: "Email and password are required." or
  "Incorrect email or password.".
- **MCP answers one caller, and a body it cannot read is an invalid
  request.**
  - **One caller.** On `/mcp/{secret}`, `tools/call` preferred a bearer
    token sent beside the link, while `tools/list` read only the link. So
    with both sent, the call read the bearer's record, not the link's. On
    bare `/mcp`, an OAuth client's tool list was not gated by its own
    account. Now the link's subject wins on `/mcp/{secret}`, and the
    bearer's account decides on `/mcp`, for both methods.
  - **Unreadable bodies.** A body of `null`, a number or a string was an
    unauthenticated 500. It is now -32600 "Invalid request". `arguments`
    that are not an object get -32602 "Tool arguments must be an object".
  - **Boot.** A tool function without a docstring, or a tool class whose
    constructor raised, stopped the server from starting. The module is now
    left out and logged.
- **Configuration does what it says.**
  - **Blank keys.** A key written with no value (`LOG_NAME:`) read as the
    string "None". That gave file logging to a file named "None",
    `None/files/...` links, `Server: None/1.5.3`, and a zone named "None".
    It now reads as its default.
  - **`PG_TIMEOUT`** (default 10 s) was passed to nothing. It is now the
    connect timeout of the pool, the single connection and the SQLAlchemy
    engine.
  - **A bare-string `PROMPTS`**, which is valid, logged a JSON ERROR with a
    traceback at every boot.
  - **`POST /api/standardize`** re-ran `Config.init` on every request. That
    replaced a server's `-c` configuration, its log handlers and its
    access-log filter. A parse now initializes only when nothing is loaded.
  - **`mirobody dev --pg-url`** wrote the URL's parts into YAML bare. A
    password holding " #" or ": ", starting "*", or "07" was changed. Each
    part is now written as a JSON string, non-ASCII characters included, and
    read back verbatim.
- **The log file keeps the boot.** The file handler opened with mode "w+",
  and uvicorn's `dictConfig` closes every handler. So the file was
  truncated when uvicorn started, and the boot lines were lost. It now
  appends, in UTF-8.
- **A provider pull runs once per interval across instances.** Each
  instance decided from its own memory whether a pull was due, and released
  the lock when it finished. So with two instances, every pull ran twice. An
  instance now reads the persisted last run under the lock, and skips inside
  the interval. The aggregation job also stops writing a stats row to
  `th_ephemeral` every four minutes, which nothing read.
- **An OSS download no longer blocks the server.** `get_object` ran in the
  executor, but the stream was read on the event loop. That held every
  other request for as long as the file took.
- **Garmin data arrives, and decodes under the names Garmin sends.**
  - **Pull.** The pull loop wrote the account id over the batch's Garmin id
    and set no `theta_user_id`. So the backfill, the only pull Garmin does,
    was filed under "data" and decoded to nothing.
  - **Link.** The callback asked `/user/id` before the access-token
    exchange. So the link stored an empty Garmin user id, and every later
    push was dropped while the webhook answered 200.
  - **Decoding.** `stressDetails`, `pulseox` and `allDayRespiration` pushes
    decoded to nothing, and stress read a field no payload carries.
    Activities read fields Garmin does not send. HRV samples were offset
    from calendar-date midnight instead of the night's start. Moderate and
    vigorous minutes were swapped between medium and high intensity.

  All are fixed; existing links must relink (Upgrade notes). To tell:
  Garmin stress, SpO2 and respiration series appear.
- **A device re-pull stores no second copy, and a webhook that saved nothing
  says so.**
  - **Duplicate copies.** Oura, WHOOP and Garmin passed the per-pull
    `msg_id` as each record's identity. So every re-pull of the same daily
    summary inserted another copy, a regression against 1.4.4. The identity
    is now the vendor's own record id.
  - **Silent failures.** `post_data` answered success when the payload
    saved nothing, such as a Garmin push for an account nobody linked, so
    the vendor never retried. It now answers failure when the payload
    carried anything. An empty payload, and a Garmin deregistration, still
    succeed.
  - **Unregistered slugs.** A link to an unregistered slug was answered as
    linked; it now answers 400.

  To tell: re-pull twice, and the count is unchanged.
- **Device readings carry the right value and time.**
  - **WHOOP calories.** A cycle's kilojoules, the whole day's energy, were
    filed as active calories, on top of the workouts. They are now
    `dailyTotalCalories`.
  - **UTC midnight.** An explicit `Z` or `+00:00` midnight was read as the
    person's local midnight.
  - **Missing times.** WHOOP records without a start, and recoveries
    without `created_at`, were stamped with the pull time. They now decode
    to nothing. Open Wearables dropped a sample whose timestamp already
    carried a negative offset.
  - **Apple sleep.** `mirobody import apple` gave a night no total sleep,
    while a push did. Both now emit it.
  - **Apple percentages.** A watch's SpO2 or body fat of 0.98 (a HealthKit
    fraction) was stored as 0.98 %. Push and import now store 98 %.
  - **Offset zones.** A summary for a person with an offset zone
    (`+08:00`) moved 8 hours.
  - **Case variants.** A device's `bloodglucoses` was dropped; the
    indicator lookup is now case-insensitive behind every helper.
  - **Out-of-range summaries.** They were stored as ordinary readings. They
    are now refused and counted; an out-of-range series point keeps its
    tag.
- **A vendor outage no longer costs a link.**
  - **Lost links.** Any WHOOP refresh failure, a timeout included, deleted
    the link. A refused refresh (`invalid_grant`) now marks the link
    "reconnect" and keeps it, and a timeout or a 5xx retries next run.
  - **Expired credentials.** Three vendor outages expired a working
    credential for the life of the process; only a vendor refusal counts
    now.
  - **Bad pages.** WHOOP's paginator stored a 401 as an empty record, and
    sent one collection's page token with the next.
  - **Endless retries.** Oura retried a 429 forever.
  - **Ignored push failures.** A failed push now fails the account's run.
- **Erasing, correcting and merging readings keep the record whole.**
  - **Erasing a corrected reading.** It left the original behind, and the
    view showed it again; erasing an older row of the chain failed. The
    whole amendment chain now goes.
  - **Erasing by name.** `DELETE /api/data?indicator=%` (or `_`) erased
    every reading. The name is now matched literally. An erase by name, or
    of everything, also deletes the matching device points in
    `series_data`.
  - **Device re-syncs.** A re-sync re-sending the original value amended a
    person's correction back. A correction now holds against a re-sent
    value; corrections made before this release are not protected.
  - **No-op edits.** A redate onto the time a reading already had, and an
    `amend` that changed nothing, wrote a duplicate amendment. They now
    write nothing.
  - **Account merges.** A merge aborted on the foreign key when the losing
    account had corrected a reading both accounts held. Such a chain is now
    kept once, on the winner.
  - **Repair sweeps.** The repair sweep compared its window shifted by the
    UTC offset, so in Asia/Shanghai it retracted the wrong readings.
- **Daily summaries and derived values are computed, and on the right day.**
  - **Derived values.** Sleep efficiency, heart-rate range and glucose CV
    were never written: their query called a SQL function no schema
    defines. They now use the day's elected inputs, and carry their unit and
    zone.
  - **All-users recalculation.** It bound every task to no person, and
    wrote nothing.
  - **Trigger cursor.** On a host off UTC it lost updates; it is now UTC.
  - **Daylight-saving days.** They were summed over 25 or 23 hours. A day
    now ends at the same wall clock the next day, in the row's zone.
  - **Non-numeric points.** One non-numeric point stopped aggregation for
    everyone. It is now skipped, and each person-day fails on its own.
  - **Sleep onset latency.** It read 12:00–12:00, so a nap started the
    night. It now reads the 18:00 window from the night's first in-bed.
  - **Election.** It stopped after 5,000 cells, so a window's newest days
    were never elected. A duplicated sync's 40-hour sleep total was
    elected; it is now rejected.
  - **Large days.** A day with more than 5,000 tasks skipped GMI and the
    custom derived methods.
  - **Failed queries.** A query that failed reported "no data"; it now
    fails.

  A summary row now carries its zone. So a day whose series zone differs
  from the account's is written as a new row at its first re-aggregation,
  not as an amendment.
- **"My son has a cough" is not the writer's cough.** The journal
  lower-cased only the assertion. So a model answering `"subject": "Other"`
  was read as the writer, and a kind spelled `"Symptom"` was refused. Kind
  and subject are now read whatever their case. A subject outside the enum
  is skipped as unclear.
- **Uploads read what the file holds.**
  - **Text files starting "BM".** A CSV or text file starting `BM`
    (`BMI,Weight,Date`, `BMD L1-L4`) was taken for a bitmap.
  - **Encodings.** A UTF-16 export decoded as mojibake. A GBK CSV was
    stored empty and reported a success, and a UTF-8 BOM stayed in front of
    the first header cell.
  - **Transparent images.** A transparent PNG lost its black text against a
    black background.
  - **Spreadsheets.** A cell holding a line break or a `|` split one
    spreadsheet row into two or added a column.
  - **Word tables.** They all landed under the last heading.
  - **Photos without text.** A photo with no text failed its upload as if
    no vision model were configured.
  - **HEIC photos.** They were sent labelled `image/jpeg`. They now go as
    `image/heic`, and a model that cannot read HEIC refuses them.
  - **Full-width ranges.** A range printed `3.5～5.5` was not read by the
    table rules.
  - **The demo check-up PDF.** A label line above the table hid its nine
    rows from the rules.
  - **Failed OCR pages.** A PDF whose page failed OCR was cached by its
    hash, and the page was never read again.

  To tell: `demo/upload/you_annual_checkup_2026-05.pdf` stores its nine
  rows labelled `rules:table@v1`.
- **An upload that failed says so, and its count is what was stored.**
  - **Storage failures.** A storage failure was logged and the upload went
    on to report success. It now fails the upload.
  - **Readings that were not stored.** A batch whose readings could not be
    stored read "12 readings, completed" over an empty record. It now
    fails the file with the reason, for example "none of the 2 readings
    could be stored (impossible_time_range=2)". `indicators_count` is what
    was stored.
  - **Misread years.** A report date misread more than a day ahead (2062
    for 2026) dated every reading. The time gate then refused them all. It
    now counts as no date.
  - **Abstracts.** A failed abstract read "Contains relevant content,
    processed successfully". It now says no summary could be generated, and
    a text upload's abstract is written by the text model.
  - **Untranslated messages.** Seven progress and error messages showed
    their locale key, such as `excel_processing_success`.

  To tell: a file whose readings are all refused shows as failed with its
  reason.
- **Chat attachments and deletions act on their own file.**
  - **Same-named attachments.** Two attachments named `image.png` both
    wrote their result to the first one's row, and left the second
    unprocessed. A failed attachment was shown as completed.
  - **Failed attachments.** A failed attachment replaced the person's
    question in the chat history with "File upload failed ... Error: …".
  - **Deletions.** Deleting a batch of files spanning two care-circle
    records erased every file's readings under the first file's owner, and
    stopped at the first erase that raised.
  - **WebSocket uploads.** An upload accepted a chunk index outside the
    declared count, and kept failed files' bytes until the socket closed.
    It reported a genotype file's size on another file.
- **An `llm_type: anthropic` entry behaves like the others.**
  - A key the setup page replaced never reached the Anthropic client built
    first. The entry's `timeout` and `max_retries` reached no client.
  - A structured answer cut at `max_tokens` lost every row. It now keeps
    its complete part, as the OpenAI-compatible path did.

## 1.5.3

Postgres is the only state service and deployment is one image; the journal
takes anything, and a medication written in it goes onto the list.

### Added

- **The web client lists every entry, counts what is new, and exports it.**
  The Indicators page could show one indicator's readings at a time, nothing
  said what had arrived since the last visit, and nothing downloaded the
  standardized values. `GET /api/v1/health-indicators/records` pages visible
  entries across all indicators; `GET /api/v1/data/data-delta?since=` counts,
  by source, the entries whose current period began after `since` (a
  correction keeps its entry's period, a retraction ends it, a reassertion
  starts a new one), and `created_since` on the records route lists exactly
  those. `GET /api/v1/health-indicators/export` downloads the same rows as CSV
  or JSON, standardized value and unit included; `GET /api/user/data-export`
  gives the caller's own rows as a JSON page or an NDJSON stream whose footer
  says whether it finished. All four read `PostgresHealthQuery`. To check:
  upload a report, correct one reading, and the delta still counts it once.
- **The journal takes anything; a medication in it goes onto the list.**
  The 记录 box wrote complaints, diagnoses and readings and refused the rest:
  a medication was "log it with your medications" and a meal "not a record".
  A medication part now becomes a `kernel.meds` mention, and
  `reconcile_mentions` decides: a new plan (unconfirmed, labelled as from the
  journal until corrected), a drug already listed left alone, "stopped X"
  stopping the active plan. The model gives the words; the schedule is parsed
  from them, and 每天早晚 now parses as twice a day (it read as once).
  Anything else is kept as an uncoded `note`, so nothing typed is lost. To
  check: log "每天早晚吃二甲双胍500mg，午饭吃了面" and find metformin under
  指标 › 用药 and the noodles in that day's log.
- **Medication plans have an HTTP surface and a tab under 指标.** The model
  had a store and no way in or out of the web. `/api/v1/medications` lists,
  corrects, stops, resumes (opening a new course) and voids plans; each state
  change writes its course in the same transaction, a family member with a
  read grant can list but not write, and a plan the caller may not read
  answers 404 like a missing one. An instruction's own words ("饭后") are kept,
  encrypted, where the structured schedule has no room for them. See
  `docs/medications.md`.
- **`/mirobody.json` names the records, delta and medication surfaces.**
  `__IS_INDICATOR_RECORDS_ON__`, `__IS_INDICATOR_EXPORT_ON__`,
  `__IS_DATA_DELTA_ON__` and `__IS_MEDICATIONS_ON__` follow whether each
  router is mounted, and the bundled client hides what is off.

### Security

- **A personal MCP link outlived the sharing that allowed it.** A link named
  only whose record it read, so when Mom stopped sharing, a family member's
  REST calls were refused (403) while their link kept returning her record for
  up to 30 days. The same gap left links working after removal from the
  circle, after the creator's account was deleted and after a 1.5.2 H1
  take-back. Also: Mom's own link and the one a family member made for her were
  the same URL, so the family member's "revoke" cut off her client; she could
  neither see nor revoke other people's links; and "regenerate" returned the
  first link with its expiry unchanged. Links now live in
  `th_personal_mcp_url` as a hash, one per creator and subject. Every call
  checks expiry, revocation, both accounts, the creator's `tokens_valid_after`
  and, for a family member's link, `resolve_subject`, and refuses with 401 on
  any method. `GET /personal/mcp` lists the links you made and the ones
  reading your record; `DELETE /personal/mcp/{id}` revokes either kind;
  `POST` replaces your link with one valid for 10 days from creation, never
  extended (`MCP_URL_TTL_DAYS`, was 30). Stopping sharing or leaving the
  circle also revokes the family member's link, so sharing again later does
  not bring it back. Settings shows the expiry, regenerate, revoke and who
  holds a link to your record. **Every link made before 1.5.3 stops working**
  (none says who made it): make a new one in Settings. To check: have Mom stop
  sharing, and the family member's link answers 401, before and after she
  shares again.
- **A read-only family member could download a whole record.**
  `GET /api/v1/health-indicators/export` took a care-circle read grant, so a
  member who could page through Mom's rows took all of them, journal notes
  included, in one CSV, while `/api/user/data-export` was already the
  caller's own only. Export is now the owner's on both routes (`403`
  otherwise), and the web client offers it only on your own record. To check:
  export with `target_user_id` set to a member who shares with you.

### Changed

- **A family member with a write grant may change medications, on both ways
  in.** The journal already let a caregiver add, stop and void another
  person's plans ("Dad stopped aspirin"), while `/api/v1/medications` refused
  every write that was not the owner's. Both now follow the grant: write to
  change, read to list. `POST /api/v1/medications?target_user_id=` adds to
  that person's record, `/api/beneficiary-users` says `can_write` per person,
  and the web client shows edit, stop and delete where the server will accept
  them. To check: with a write grant, stop a member's plan under 指标 › 用药.
- **Upgrading a 1.5.2 Compose stack works.** `deploy.sh` stopped for a
  `PG_ENCRYPTION_KEY` that 1.5.2 never wrote (its stacks used `config.yaml`'s
  placeholder); bypassed, it wrote a new `JWT_KEY` over the overlay's and
  signed everyone out, and a 1.5.2 `compose.override.yaml` made compose
  invalid. It now keeps what the old stack used (and the overlay's keys in
  charge), stops with the fix when the override names redis, removes the redis
  container, and names the unused 1.5.2 volumes. It also finds the database of
  a checkout whose directory name has capitals. Uploads 1.5.2 wrote belong to
  root, which this image's user (uid and gid 10001) could read but not add to,
  so every upload failed after an upgrade; a one-shot `mirobody_init` service
  gives the upload volume to that user before each start, which also covers a
  restored 1.5.2 archive. Steps: `docs/backup-restore.md`, "Upgrading from
  1.5.2". To check: upgrade a 1.5.2 stack; a token issued before still works,
  and an upload afterwards succeeds.
- **The one-line install no longer needs the image on Docker Hub.**
  `deploy.sh` falls back to the `docker.1ms.run` mirror when the daemon cannot
  reach Docker Hub (1.5.2 did; 1.5.3 had dropped it), and builds the image
  from the checkout when it cannot be pulled at all, refusing LFS pointers.
  The image now carries the demo seed's documents. To check: run `./deploy.sh`
  on a branch before its release.

- **The application now runs with Postgres as its only state service.** Redis
  previously held login challenges, OAuth state, counters, file cache entries,
  provider locks and worker messages, making a second database mandatory for a
  complete deployment. Expiring values now live encrypted in `th_ephemeral`,
  one-time values are consumed atomically, provider pulls hold session-level
  advisory locks, and the queue uses `th_task_queue`. A clean Compose stack
  reached a healthy server and worker with no Redis package installed; a
  scratch Postgres check exercised expiry, competing claims and lock ownership.
- **Docker deployment now uses a built application image.** The old Compose
  mounted source code and installed dependencies on first boot, so a clone was
  required and startup depended on PyPI. The multi-stage image contains the
  Python app, schema, terminology bundle and current web client; Compose pulls
  it and starts Postgres, server and worker. A local image served `/`,
  `/mirobody.json` and `/api/health` with version `1.5.3.dev0`.
- **Backups now work when a Docker VM cannot bind the destination path.**
  The upload archive previously went into the Docker VM's `/tmp` while the
  script reported success. It now streams to the host, verifies the tar, and
  only then names it as a backup; a Compose test produced readable database
  and upload archives under a host `/tmp` directory.
- **Profile refresh tasks now survive worker interruption.** Redis removed a
  task from its list before it ran, so a stopped worker lost the refresh. The
  Postgres queue claims tasks with a lease and acknowledges only successful
  work; failed work is retried and retained after five failed attempts. A
  scratch database check covered competing workers, retry and acknowledgement.

### Fixed

- **150 concurrent anonymous logins answered 500.** Every temporary-state call
  opened its own Postgres connection, so a burst on the rate-limited routes
  ran out of Postgres's 100 ("too many clients already"). The store now shares
  at most eight, and a limiter that cannot count answers 503, never 500.
  After a Postgres restart the first requests no longer fail either. To check:
  200 concurrent counts hold at most eight connections, and with the cap
  removed the same burst fails with "too many clients already".
- **A journal sentence could fail whole.** An assertion outside the schema
  (`""`, `"affirmed"`) from a provider that does not enforce it was a 500,
  losing the symptoms and readings with it. Any other value is skipped as
  `unclear`, so "没发烧" labelled `absent` is no longer written as a fever. A
  missing one (the schema requires it) reads as present unless the quote
  has a negation word, which is skipped as `unclear` too: a missed entry
  the person can see beats a wrong one they cannot.
- **A task that crashed its worker was claimed forever.** A worker killed
  mid-batch never marked the attempt failed, so the payload came back after
  every lease. A spent task is now failed when its lease runs out, and profile
  generation is bounded by the 600 seconds its lock used to expire after.
- **The in-container check did not run on the image.** `scripts/` is not in
  it and the venv moved, so step 4 of `scripts/e2e_docker.sh` failed and step
  5 could pass having read no log. The script is piped in now
  (`docker compose exec -T mirobody python - --user 1 < scripts/e2e_health_data.py`),
  and a missing container fails the check.
- **Smaller:** `shell/backup.sh` writes its files 0600 and streams the dump
  out (snap Docker refused `/tmp`); `deploy.sh` prints the port `.env` sets,
  and finds the image by service, where an image without "mirobody" in its
  name ended the script silently;
  "每天两次…每天三次" is no parse instead of the first count, and "早、晚" and
  "as required" are read; voiding a plan closes its open course; the NDJSON
  export says `complete: false` when the record changed while it streamed;
  two personal links made at once for one pair no longer collide.

## 1.5.2

Genotype uploads arrive as facts: one call per site, checked against a bundled
public site index, with CPIC drug-gene coverage on top. Mirobody names no drug
phenotype and no rare-disease risk from an array: the coverage tool reports
`not_determined` rather than guess from calls that cannot establish one.
[docs/genetics.md](docs/genetics.md) states the scope and the reason for each
boundary. Around it, the findings of a fresh-deploy review: MCP signs in the
way its specification says, a token works only where it was issued for, an
address is proven before it is held, and a family member you keep a record
for can take it over.

### Added

- **A virtual member can take over their own account.** The person who added
  them gets a one-time link (`POST /account/activation`, valid 7 days) from the
  member's card. Whoever opens it proves the address it names, by a code sent
  there or, where the deployment sends no mail, a password, and the account
  and all its data become theirs; they choose what the creator keeps (edit,
  view or nothing). An address that already has an account receives the
  record by merge.
- **Complaints and diagnoses resolve in Japanese, Russian and Traditional
  Chinese.** LOINC names already resolved in English, 简体中文, 繁體中文,
  日本語 and Russian (#88); ICPC-3 complaints resolved only in Chinese and
  English, and 繁體中文 not at all (發燒, 頭痛, 高血壓 all `no-match`), because
  the complaint axis never applied the zh-Hant fold the LOINC side does. It now
  does, term as written first, and Taiwan's 氣喘 (asthma) is curated under its
  own spelling. `symptoms_ja.tsv`, `conditions_ja.tsv`, `symptoms_ru.tsv` and
  `conditions_ru.tsv` are new, our own patient phrasing on the codes the
  Chinese and English files already use, with the same `!too-broad` /
  `!ambiguous` sentinels (痛み, боль; 糖尿病, сахарный диабет). The
  health-records benchmark now carries cases in all five and fails if a
  language drops out: `python -m unittest benchmarks.health_records.test_cases`.
- **Every response names its request id, and a failure quotes it.** The id
  that ties a request's log lines together was minted only for signed-in
  requests and never left the server, so "it said internal error" matched
  every error that day. Every request now gets one (the caller's
  `X-Request-Id` or `X-Trace-Id` when it is 1-64 of `[A-Za-z0-9._:-]`, else a
  fresh uuid), every response returns it as `X-Request-Id` (exposed to browser
  scripts), and the chat's internal-error message ends with
  `(reference: <id>)`. Grep the logs for that id.
- **The genetics page has a Chinese edition.** The Chinese README linked the
  genetics page in English only, although every other guide it links has a
  `<guide>.zh-CN.md`. `docs/genetics.zh-CN.md` now pairs with
  `docs/genetics.md`, and the Chinese README and the docs index point to it.
  The file-processing table also listed four vendors and a single-member ZIP
  for genotype uploads; it now names FTDNA, BGZF and a ZIP of one VCF with
  BED/TXT sidecars, as the handler accepts.
- **Phone health-store records now use device provenance.** `POST /api/data`
  resolves recognized vendor identifiers through the shipped crosswalk and
  keeps ambiguous fields uncoded. Mixed sources retain one atomic ingest and
  the response's rejected counts; submit a Health Connect heart-rate identifier
  and inspect its LOINC code and device source on readback.
- **Headless clients can read the API capability version.** `/mirobody.json`
  now serves `capability_version` and `server_version` even without a web
  client. A GET or HEAD request verifies that the route exists.
- **The offline device vocabulary can now be exported for phone clients.**
  `mirobody device-bundle [--out PATH]` writes the metric catalogue, labels,
  LOINC crosswalk and vendor fields with a canonical SHA-256 digest. Run the
  command twice and compare the bytes to check reproducibility.
- **Tracked vocabulary examples for indicators and complaints.** The earlier
  cases lived only in ignored local tests, so a fresh clone could not replay
  typical LOINC/UCUM and ICPC-3 outcomes. `benchmarks/health_records/` now
  holds a small synthetic case set and a command that checks the public APIs.
- **Small public genotype examples now ship for external parser tests.** The
  previous public truth lived only in ignored maintainer corpora, so a wheel
  user could not reproduce cross-format normalization. Thirteen pinned 1000
  Genomes HG00096 calls across twelve genes now appear as five vendor-shaped
  exports plus both genome builds, gzip/BGZF and ZIP renderings under
  `mirobody/testing/genomics/`. A separate public no-call and female X call
  exercise conservative statuses. `canonical.json` and `manifest.json` pin
  expected results and source hashes; the tracked benchmark test checks them
  without downloading a whole genome.
- **Genotype uploads now publish an atomic active set.** A failed batch used to
  leave partial data while still reporting completion, and a repeat upload
  duplicated rows. The new set remains hidden until every batch and row count
  pass; another upload replaces it. The public 1000 Genomes end-to-end check
  uploads nine public renderings, including gzip/BGZF/zip and both genome builds,
  and observes one active set after each replacement.
- **Genotype calls are checked against a bundled public site index.** 1.5.1
  stored each row as uploaded, with no reference build, REF/ALT or strand
  check. A SHA-256-pinned dbSNP 155 Common extract now maps 489 SNVs across twelve
  pharmacogene regions in both GRCh37 and GRCh38; the public two-site upload
  and Agent path uses the packaged asset. One PGP 23andMe v5 export has
  262/625,705 observed rsIDs covered and one PGP AncestryDNA v2 export has
  340/677,436. This is limited regional coverage, not a full chip or rare
  variant catalogue; unmatched rows remain `unresolved`.
- **Normalized genotype queries, VCF export and a bounded CPIC coverage tool.**
  The old genetic tool could only read rsIDs. It now offers an overview, gene
  and build-specific region search; authenticated users can export mapped
  GRCh37/38 VCF, and the Agent/MCP can check CPIC A/B drug-gene links without
  inventing a phenotype. The public two-site integration test checks upload,
  MCP, VCF and real Agent answers. The site index covers twelve regions, so a
  call outside them stays `unresolved` and is still found by rsID.
- **Genotype uploads are no longer readable through the Agent's document mounts.**
  The file projection previously exposed raw genetic exports through
  `/uploads/` or `/library/`, bypassing the bounded genetic tool. Both mounts
  now exclude genetic files; a public-upload database check exercises each
  projection. The CPIC tool also names missing and no-call definition rsIDs,
  allowing an answer to cite the actual coverage gap instead of only counts.
- **VCF export now carries upload provenance and natural contig order.**
  Lexical chromosome ordering could put 10 before 2, which downstream VCF
  tools may reject. The exporter walks each indexed chromosome in numeric
  order and includes the format, vendor and normalization versions in its
  header; the public upload round trip checks both.
- **Genotype batches now insert as column arrays.** The per-row executemany
  path took 80.254 s for 1.3 million public GIAB HG005 SNVs, over the 60 s
  budget for a whole-chip import. One SQL insert per 50,000-row batch took
  42.074 s on the same isolated PostgreSQL host; both runs activated all
  1.3 million calls. The benchmark script pins the public source SHA.
- **The Genomics Data page now ships in the bundled web client.** The page has
  a dedicated upload entry, processing state and active-set summary. Its source
  passed 167 tests, lint with zero errors and the open-source build; the local
  backend serves the copied hashed assets. The page accepts `.bgz/.bgzf`,
  describes ZIP sidecars in all four languages and uses a stable completion
  message. A Chrome check saw the active-set card update after a public-data
  replacement, and a public VCF dispatched through the page's file-input
  handler activated a two-row set.
- **Mapped genetic calls have a bounded FHIR Variant export.** The authenticated
  `export.fhir.json` route represents selected rsIDs with the STU3 assessment,
  reference assembly, coordinate, REF/ALT and allelic-state codes. Missing and
  unrepresentable rows are named rather than silently treated as normal. All
  nine public upload formats reproduce the two-site truth in this export.
- **`mirobody migrate-genotypes` for 1.5.1 data.** The new reader only sees
  active sets, which otherwise hid legacy rows on upgrade. The command moves
  each person's latest old file into an active set with raw calls marked
  unverified; a public-data migration check verifies both visibility and safe
  reruns. Re-upload the source to obtain verified GTs.
- **Pinned CPIC releases can be installed and selected without executing SQL.**
  Previously the coverage tool could only read the bundled v1.60.0 extract.
  `mirobody fetch cpic --version vX.Y.Z` now validates the public dump's COPY
  data and installs an immutable extract; `CPIC_VERSION` selects an exact or
  locally newest installed version at query time. Public v1.59.1 and v1.60.0
  dumps passed the offline fetch and selection checks.

### Security

- **The webhook routes wrote into any account, unauthenticated.**
  `POST /api/v1/pulse/{platform}/webhook` and `/{platform}/{provider}/webhook`
  took no credential, and the Apple platform reads the account from `user_id`
  in the body: one anonymous POST added a medication to another user's plan.
  They now answer 404 unless `COLLECT_WEBHOOK_SECRET` is set, require it
  (`X-Webhook-Secret` or `?secret=`) when it is, never reach the Apple
  platform, and drop `theta_user_id` / `app_user_id` from the payload.
- **A genotype file without its header went to the extraction model.** The
  classifier keyed on the column header, so a 23andMe export with its comment
  lines removed took the document path and its calls reached two model
  requests. Rows shaped like calls, and any `.vcf` / `.vcf.gz` / `.vcf.bgz` by
  name, now take the genetic path on upload, in chat and in the agent's file
  mounts; the reader refuses them with a request for the original export.
- **The shipped placeholder `JWT_KEY` signed tokens on the network.** The
  placeholder check ran only under `PRODUCTION: true` and the default bind is
  `0.0.0.0`, so `mirobody serve` from a clone accepted tokens forged from the
  public string. Off loopback the run now gets its own key and says so.
  `deploy.sh` draws its generated keys from `/dev/urandom`, not `$RANDOM`.
- **`/files` checked who uploaded a file, not whose record it is.** A report
  a carer filed for someone could not be opened by that person, and anyone
  allowed into the carer's record could open it. Access now follows
  `query_user_id`, the column the file list already filters on.
- **A virtual member's address came from the client.** `POST /api/user/virtual`
  stored whatever address it was sent, and the account sat read-write in the
  caller's circle, so a real address put that person's future sign-ins
  inside it. The server now mints an undeliverable `@virtual.invalid`
  address, marks the account `managed_by` its creator, and never signs anyone
  in to it.
- **Anyone who knew a session id could read and write that conversation.**
  The agent's checkpoint thread was the client-supplied `session_id` alone, so
  a second account posting a known id resumed the first account's turns (the
  model repeated its LDL and HDL back) and its own message became part of the
  owner's next turn. Threads are now `<owner>:<session>`
  (`agent/checkpointer.py::thread_for`); `90_retire.sql` re-keys existing
  threads under their first message's sender. To check, post someone else's
  session id: the answer says it is the first message.
- **`POST /password/register` took over any account without a password.**
  Every account made by email code, Apple or Google has no password hash, and
  registering its email set one and returned that account's tokens. It now
  creates new accounts only; an existing email answers -4.
- **`POST /api/v1/pulse/{platform}/token` issued a 30-day token without
  checking anything.** The provider's `_validate_credentials` was its only
  proof, and the default accepts everything, which every shipped provider
  inherits. A provider that does not override it now answers 401.

- **A passkey protected nothing.** An account with MFA on signs in with an
  AAL1 fallback token, and no route ever asked for more. Every request of such
  an account now needs `aal` >= 2, except the WebAuthn and session routes that
  raise it and the settings read the web client makes first; the client
  already answers `403 ERROR_AAL2_REQUIRED` by running the passkey upgrade and
  retrying. Turning MFA off, minting an MCP URL and `/mcp` are gated too. MCP
  clients an MFA account authorised before this carry no `aal` and must be
  authorised again.
- **The assurance level no longer launders through a refresh.** A refresh
  token was accepted as a bearer credential (60 days), and `/oauth/token`
  accepted ANY valid token as a refresh token, returning a fresh 30-day token
  with no `aal`. Refresh tokens are now refused as bearers, the token endpoint
  requires a refresh token issued to the presenting client, and `aal` rides
  from the authorising session through the code, the tokens and every refresh.
  `/mcp`, `/personal/mcp`, the chat service and the WebAuthn routes decoded
  the header a second time and took a refresh token too; they no longer do.
- **An MCP client's token worked on every REST route.** A connector granted
  `mcp:read` could call `DELETE /api/data?all=true`. Tokens from
  `/oauth/token` now name this server's MCP endpoint as their audience
  (RFC 8707), are accepted only there, and cannot approve another client.
  Connectors authorised before 1.5.2 get a 401 and refresh.
- **The out-of-band MCP sign-in handed out the approver's web session.**
  An unauthenticated `tools/call` returned a sign-in link with a `state` the
  caller chose, and `/oauth2/check_state/{state}` then returned the web token
  of whoever approved it, to anyone, repeatedly. Both are gone, with the
  never-working `credentials` grant. `tools/call` without a valid token now
  answers 401 with `WWW-Authenticate` naming
  `/.well-known/oauth-protected-resource/mcp` (RFC 9728), and OAuth with PKCE
  takes over.
- **Registering an address did not prove it.** A password registration for
  someone's address became the account their later code sign-in landed in,
  with the claimant's password and invitations still live. Where mail is
  configured, `/password/register` now needs the code sent to the address
  (`__IS_SIGNUP_CODE_ON__` in `/mirobody.json`). A code sign-in to an account
  whose password was never proven clears that password and ends every earlier
  session (`tokens_valid_after`), and such an account cannot accept an
  invitation until then.
- **OAuth: PKCE and `redirect_uri` are checked.** The metadata advertised
  S256 and nothing verified it. A redirect flow now requires
  `code_challenge_method=S256`, and the token request must present the
  matching `code_verifier` and the same `redirect_uri`. A signed-in
  `GET /oauth/authorize` no longer puts the session token in the redirect URL.
- **Chat attachments are checked for ownership.** A request named its files by
  key and nothing asked whose they were: a key taken from someone else's
  shared conversation was downloaded, extracted into the caller's record, and
  its row rewritten. Keys another account holds are now dropped before the
  fetch, and the upsert touches only the uploader's own row. Attachment bytes
  are no longer copied into Redis (base64, an hour, keyed by file key alone).
- **Sign in with Apple and Google is removed.** Neither the web client nor
  anything in this repository called `/apple/verify` or `/google/verify`, and
  the Apple path checked no audience, so an id_token issued to any app signed
  its holder in here and matched their account by email. `APPLE_*` and
  `GOOGLE_CLIENT_ID` are no longer read, `/mirobody.json` drops its two sign-in
  flags, and `health_app_user.apple_sub` is kept but no longer written. Sign-in
  is by email code or password. `ensure_user` is now the one find-or-create by
  email (it was two, one of which raced).

### Changed

- **The genetic tools say what they could not match.** `query_pharmacogenomics`
  dropped an unknown drug silently when another matched
  (`["clopidogrel", "warfarin", "notadrug"]` said nothing about the third); it
  now notes `no CPIC A/B gene-drug pair for: notadrug`. `query_genetic_data`
  refused `chr10` and `chrM`; they are read as `10` and `MT`.
- **`convert_unit` no longer reports Infinity or NaN as a conversion.**
  `1e308 g` to `ug` answered `success: true, converted: Infinity`; a
  non-finite value or result is now refused with a reason.
- **An upload's results no longer race its own row.** The Data page upload
  inserts `th_files` rows after the whole batch, while indicator extraction
  and genotype processing wrote to their row as soon as they finished; one
  that finished first matched no row (`File not found for update`), and the
  report date, readings count or final status were lost. They now wait for
  the batch insert.
- **A multi-file upload session filed every file twice.** Processing started
  once the files that had begun to arrive were complete, which in a two-file
  batch was after the first file and again after the second. It now starts
  once, after every file `upload_start` declared. The web client sends one
  file per session and was not affected.
- **An upload with no abstract from its handler lost its generated name.**
  The fallback abstract extractor called its text helper with two arguments
  it did not take; the `TypeError` came before any model call. PDFs and
  images now get their name and abstract on that path too.
- **Merging two accounts orphaned the losing one's data.** `/email/bind`
  merges an account into the one that already holds the address. Its table
  check asked for `public.<table>` while the shipped config puts the tables in
  `theta_ai`, so nothing moved and the losing account was still closed.
  Medications were not on the list either. Both are fixed, checked against a
  real Postgres.
- **Asking on someone's behalf answered as if the record were the asker's.**
  The agent read the other person's record but was never told so. Answers said
  "your cholesterol" over her numbers and flagged `mom_lab_2025-11.md` as "not
  yours". Asked "妈妈的胆固醇", the model guessed `member="妈妈"`, the circle
  check refused it, and a person who could read the record was told they could
  not. The chat layer now passes the record owner's name (`record_owner`) and
  the prompt says whose record it is; it no longer carries the raw `user_id`.
  To check, switch to Mom and ask 「妈妈的胆固醇这几次是怎么变化的？」: the
  answer reads her record and no tool call is refused.
- **No tool takes `member` any more, on either surface (breaking for MCP
  clients).** Whose data a call reads is its authentication: the MCP token or
  URL, or the record a chat turn was opened on and authorised for. One call,
  one person. A `member` argument is refused as an unknown parameter.
- **`query_health_indicators` has five parameters: `keywords`, `indicators`,
  `start`, `end`, `view` (breaking for MCP clients).** `resolution` ×
  `aggregate` was eighteen cells with two refused, and `limit` applied to one;
  `view` is one enum, `raw | minute | hour | day | week | month | stats |
  latest`. Raw rows are capped at 50 per indicator (`query.ROW_CAP`). What
  `stats` counts is no longer the caller's choice: per series and local day,
  the elected authority where one was published, every reading otherwise. The
  old `resolution=raw` basis averaged a watch's and a phone's totals for one
  day together; the old `day` basis dropped a morning blood pressure followed
  by an evening one. The REST route takes `view` too; `resolution`,
  `aggregate` and `limit` are ignored there, and the browser's reading list is
  capped by `collect.REST_ROW_MAX` (200, what it asked for). Ask for `view="stats"` and the meta
  line reads `view=stats`.
- **`query_genetic_data` dropped `include_nearby`, `nearby_range` and `limit`
  (breaking for MCP clients).** "Nearby" was physical distance, which is not
  linkage: a proxy for an untyped site needs an LD reference panel, and the
  code only looked around sites that WERE typed, where no proxy is needed.
  What remained is a region query, which `chromosome`/`start`/`end` already
  are. Direct rows are capped at 100 (`ROW_CAP`); a gene selects at most seven.
- **MCP clients got `isError: false` on a failed record-tool call.** The
  record tools report `status`, never `success`, so a refused or failed read
  arrived as a successful result whose text began "error (". `status: error`
  now sets `isError`.
- **`GET /mcp` answered a JSON-RPC parse error.** It now answers 405 with
  `Allow: POST, OPTIONS`, as Streamable HTTP specifies for a server with no
  event stream.
- **A turn on someone else's record names them the way the asker does.**
  `record_owner` is the care circle's label ("妈妈") before the account name.
- **Deleting every file of a message deleted nothing.** It looked the files
  up by `created_source="file_upload"`, a value nothing writes, found none, and
  answered success while the rows, the stored objects and their readings
  stayed. It now finds them by the message id within the caller's files.
  `th_files.created_source` is now `data` or `ask`, after the web client's
  tabs (it was `web_drive`/`web_chat`); `90_retire.sql` renames existing rows.
- **Parameters and state nothing read are gone.** `POST /api/chat` no longer
  accepts `user_name`, `token` or `trace_id` in its body (none was read; the
  request id travels in `X-Request-Id`). A tool's injected `user_info` is
  `{"user_id"}` only, on both surfaces: `token`, `session_id` and `success`
  reached no tool. Removed with no caller: `collect/core/database.py` (its one
  live path, the provider list's record counts, always returned nothing), the
  provider webhook-management methods (`get_webhooks`, `check_format`,
  `sync_user_devices`, the raw-data readers), `mcp.call_global_tool`,
  `get_global_tool_count`, `reset_global_tools`, and the agent's
  `FILE_CACHE_TTL`/`FILE_CACHE_MAXSIZE` reads. The prompt no longer renders
  `user_name` (always "User"), `language` or `user_info`; a deployment's own
  template naming them must drop them.
- **Every upload left a copy of the document in `/tmp`.** Each file handler
  saved the upload to a temporary file that only the text handler reads and
  nothing deleted: eight lab reports in the demo container. The copy is now
  deleted as soon as the handler returns. Upload a file and `ls /tmp`.
- **`DISALLOWED_TOOLS: [eval]` turns the REPL off**, as the agent README said
  it did; it only ever filtered the MCP tool list.
- **MCP no longer advertises `prompts`.** It answered `prompts/list` with an
  empty list; now neither is offered and the method is not found, as for
  resources. `/api/health` counts tools through `McpService.tool_counts()`.
- **The embedding surface is gone.** Nothing had embedded since 1.5.0 deleted
  the semantic tier, but `mirobody/utils/embedding.py`, `LLMConfig`,
  `Config.get_llm`, the `UTILS_EMBEDDING_MODEL` route, four `*-embed` MODELS
  entries and a doctor row outlived it, and every boot of a DeepSeek- or
  Anthropic-only deployment warned that a feature that does not exist had no
  model. A config still setting `UTILS_EMBEDDING_MODEL` or
  `EMBEDDING_PROVIDER` is told at boot that nothing reads it, and a MODELS
  entry still carrying `embedding:` is named by the unread-key check.
- **`query_genetic_data` stopped refusing placeholder coordinates.** Some models
  fill every schema field, sending `chromosome: ""`, `start: 1`, `end: 1`,
  `build: "GRCh38"` beside `gene`; any of those counted as a region, so the call
  was refused as two selectors and retried in the same shape (gpt: 4-6 refusals
  a turn). A region is now asked for by naming a chromosome; beside rsIDs or a
  gene the coordinates are ignored, and coordinates alone are refused for want
  of a chromosome. Ask gpt "我的 CYP2C19 基因型是什么？": one call, no refusal.
- **The system prompt is a third shorter, measured to behave the same.** The
  template went from 13,537 to 9,141 characters: tool-specific caveats that
  already ride on every tool result as `notes:` left, the depth, chart, table
  and lab-report guidance was compressed, and maintainer rationale moved into
  Jinja comments, which are not sent. Measured on 8 questions x 3 models x 2
  repetitions against the seeded stack: 48/48 before and after, tool calls per
  turn 1.44/3.44/1.56 before and 1.31/3.50/1.56 after (claude-sonnet / qwen /
  gpt). The `# Available tools` section stays although the same descriptions
  travel as tool definitions: removing it made qwen repeat identical calls (0 to
  5-8 per 16 turns) and call 24-34% more tools; claude and gpt did not change.
- **The chat agent no longer sees `resolve_indicator`, `convert_unit` or
  `normalize_unit`.** `query_health_indicators` already resolves names to
  LOINC and values to the catalogue's unit; those three serve an MCP client
  holding readings of its own, and stay there.
- Focused health trends could send models toward summary queries without chart
  points, repeat lookups after enough data had arrived, or mix unlike units on
  one chart axis. The Agent prompt now gives valid point, summary and latest
  query shapes; bounds retries; uses separately labeled charts for unlike
  units; and avoids calling a value normal when the report's range is absent.
  `benchmarks/local_agent/compare_mimo_bonsai.py` replays the mixed-unit and
  same-unit chart questions, among six synthetic cases, against any
  OpenAI-compatible model server and records each tool call and reply.
- The 40-question Agent check previously counted generic "no question" replies
  as answered. It now marks them invalid. On pinned public two-site truth,
  Qwen selected the expected tool and gave a valid first answer in 37/40
  questions, with zero automated forbidden-claim alarms; targeted reruns
  recovered the three misses across configured Qwen and OpenRouter GPT.
- Some public whole-genome VCF uploads were not recognized: BGZF has multiple
  gzip blocks, a Big-Y archive ships one VCF with BED/TXT sidecars, and one
  WGS header exceeded the 16 KiB sniff window. The parser now validates each
  BGZF block, permits one VCF with bounded and CRC-checked sidecars, refuses a
  second genotype-looking sidecar, and reads
  up to 256 KiB of header. Chat attachment classification and legacy file
  mounts use the same bound, so a long-header VCF or `.bgz` cannot appear as
  a document. All 17 accessible public PGP genotype exports classify; the
  public HTML report remains rejected. All 17 original public PGP genotype
  exports activated through isolated WebSocket/PostgreSQL checks, including
  two BGZF WGS files with 4,741,304 and 5,017,551 rows. Their VCF GTs are
  self-described and do not assert whole-genome catalog coverage.
- The public Big-Y ZIP reached the database but did not fit a three-character
  chromosome or a 100-character REF/ALT column: two alternate contig names and
  four ALT strings are longer. The genotype table now stores those raw fields
  as text, and schema replay widens a table created with the narrower columns.
  The public 444,297-row
  Big-Y upload activates and remains queryable. A failed driver statement used
  to log a traceback that could quote bound genotype values; the central SQL
  writer now logs only the error type and counts for driver exceptions.
- Public Ancestry PAR rows were stored but the region tool refused `PAR` and
  required a reference build they did not have. `query_genetic_data` now
  accepts an explicit `build=raw` region, labels its unverified coordinates,
  and indexes raw positions. The public Ancestry v2 export has 27,206
  X/Y/PAR/MT rows; a bounded PAR lookup is in the public end-to-end check.
  The added raw-coordinate index kept a fresh 1.3-million-row public GIAB
  import at 42.510 s, within the 60 s budget; table and indexes grew by
  280,338,432 bytes in the isolated audit schema.
- A public VCF that listed only one ALT allele was previously rejected when
  the dbSNP site listed additional alleles. VCF GT indexes now map into the
  catalog's allele order while preserving phase. The public HG00096
  rs4244285 call and all nine upload renderings pass with the packaged
  multi-allelic site index.
- Chat attachments previously classified a valid compressed genotype file from
  a truncated archive prefix and exposed its raw bytes in the Agent file
  mounts. Each attachment now gets its own scene after complete gzip/zip
  validation; the public privacy check inserts plain, gzip and zip uploads
  and confirms both mounts hide them.
- Region queries filtered by the requested assembly but could display the
  upload's other assembly coordinate as `position`. Results now return the
  requested coordinate plus `query_build`, `raw_position`, `pos37` and `pos38`;
  public GRCh37 and GRCh38 VCF uploads pass cross-build query checks.
- Sex inference used to leave heterozygous non-PAR X/Y calls counted as valid.
  Activation now marks conflicts unresolved, preserves diploid PAR calls and
  recounts `n_called` after correction; pinned public 1000G X calls pass the
  PostgreSQL activation check, including an unknown-build case.
- DeepAgents' separate conversation summarizer could receive old genotype
  tool rows and write them to a readable history file before the ordinary
  model-call guard ran. The summarization slot now redacts genotype results
  and dependent answers before summary or history writes, and overflow
  recovery clips only the redacted view. After a genotype query the Agent also
  refuses scratch-file writes and reads, while the document mounts remain
  readable. Public-call tests exercise synchronous and asynchronous paths;
  a two-question live replay now verifies three model boundaries with the
  prior genotype row and answer redacted.
- Previously mislabeled 1.5.1 genetic attachments could remain in the Agent
  document mounts even after new uploads were classified correctly. The read
  projection now hides files linked to genotype sets, plain exports with a
  genotype header, and legacy gzip/zip containers; a final content check
  refuses raw genetic bytes when cached text is absent. The public PostgreSQL
  privacy check inserts mislabeled rows and confirms both mounts hide them.
- Genetic resolver terms previously missed specific CYP2C19, MTHFR, APOE and
  HLA-B LOINC concepts or resolved ambiguous phrases as a genotype. Nine
  explicit mappings now target the named concepts and five broad phrases are
  rejected; the resolver override table records each term and target.
- Removed the frozen Traditional Chinese and Japanese README editions and their
  archive index, which contained stale links. Only the live English and Chinese
  READMEs remain; the removed editions are available in Git history.
- **A quickstart path could fail before the server started.** The checkout guide now includes clone and database setup before `mirobody dev`, the example Postgres user matches the connection URL, and the CLI's missing-database hint uses the same credentials. The Docker guide runs `doctor` in its container, and the hosted link opens the separate Cloud quickstart. Follow either path and check `/api/health` to confirm the local server is running.

## 1.5.1

The symptom axis: complaints and diagnoses in a person's own words, coded on
ICPC-3, a journal that takes a whole sentence, and an agent that reads them
beside the readings. Around it, UCUM ships with the tables that implement it,
an MCP server runs on a bare `pip install mirobody`, and deleting an account
now deletes it and ends its sessions.

### Added

- **An MCP server that runs on `pip install mirobody` alone.** `mirobody mcp`
  (or `uvx --from mirobody mirobody-mcp`) serves the shipped vocabularies over
  stdio: no database, no key, and nothing but the library and numpy loaded.
  `standardize_reading` answers a reading as printed with a FHIR Observation
  carrying its LOINC code and UCUM unit (`血红蛋白 13.5 g/dL` gives 718-7), and
  points a complaint (发烧) at `standardize_complaint` rather than code it;
  how it decided rides in a `coding-decision` extension, so the resource
  passes strict R4 validation. `standardize_complaint` codes a complaint or
  diagnosis on ICPC-3, and
  `standardize_report` a whole report when `[parse]` and a model key are
  there. Four prompts and two resources (the vocabulary releases and their
  notices, the indicator catalogue). Checked with the official MCP SDK's own
  client. `server.json` is the MCP Registry entry; publishing it is a
  separate step.
- **`mirobody.standardize_reading`**, the same Observation from the library.

- **Two ICPC-3 axes.** `mirobody.translate.resolve_symptom()` turns a
  complaint in a person's own words into one ICPC-3 S code, and
  `resolve_condition()` turns a named diagnosis into one D code. Each abstains
  with a reason rather than guessing, on the same contract as `code()`: three
  outcomes, a decision id, no guess. They are separate indexes and the caller
  picks, so 发烧 answers only as a complaint and 高血压 only as a diagnosis.
  The vocabulary ships verbatim under CC BY-ND, 1,218 codes in `res/icpc3/icpc3.tsv`
  with its NOTICE; the everyday Chinese and English spellings that reach it are
  ours, Apache-2.0, and hold no ICPC-3 term in any language, because WONCA
  licenses translations of the electronic version separately. Display names are
  ICPC-3's English. A coding names `icpc-3+<digest>`, a stamp over the shipped
  terms and our surfaces, because ICPC-3 publishes no release number in the
  data we hold.
  The classification's index words are deliberately not shipped: 1,273 of
  3,139 of them (40.6%) are character-identical to a SNOMED CT description on
  the same code, and `res/` carries no SNOMED CT derivative.

- **`/api/v1/journal`: log what a person reports, read it back by day.** POST
  one entry with `kind` of `symptom` or `condition`, GET the log grouped by the
  day it was felt, DELETE one. The day is the writer's (`tz`, else the
  `X-Timezone` header; a `tz` no zone answers to is refused), and an entry
  deleted can be logged again; a device
  re-sync does not bring a deleted reading back. No new table: both are one
  self-reported observation, so they inherit the append-only history, the day
  placement and the coding trail. The list gives both names, the person's words
  and the classification's, and keeps the entries the vocabulary could not
  place with the reason attached. The agent and MCP clients read them through
  `query_health_indicators`, as a table of their own beside the readings, so
  "was my blood pressure up on the days I had headaches" is one call; the web
  client's Indicators tab still lists readings only.

- **One sentence, every entry it states.** `POST /api/v1/journal/sentence`
  takes what a person typed ("我头疼，血压150/95，没发烧") and writes a
  headache, a systolic and a diastolic reading. A model splits and types the
  parts and is never asked for a code: each part is coded at write time on its
  own axis, LOINC for 收缩压, ICPC-3 for 头疼. A part the sentence does not
  quote, a negation, a guess, someone else's condition and a medication are
  not written and come back with the reason. Writing into someone else's
  record, the model is told whose it is, so 我爸咳嗽 in Dad's record is his. A
  typed reading is held to the ingestion range a device reading of the same
  code is (血压 400/300 is refused). On twelve real sentences
  (gemini-3.8-flash) every part was split and typed as expected. On 160
  symptoms split from real consultation texts, 22 were a fragment without its
  body site (脱落 for hair loss) or no complaint at all (效果明显); the prompt
  now keeps the site and drops improvements, which fixed 16 of the 22.
  Readings typed this way are listed in the journal and are readings
  everywhere else.

- **Body water and bone percentage carry codes.** `bodyWater` was in the
  catalogue uncoded since 1.4.0 and now carries `101684-9`; `bonePercentage`
  is new, `101686-4`, with an ingestion range. An impedance scale reports the
  mass and the percentage, and they differ in PROPERTY, so they are four rows.
  The catalogue is 316 metrics over 307 names, and `TERMINOLOGY_VERSION` is
  `1.5.1`.

- Offline resolver: Russian panel terms as real Russian lab reports print
  them (МЕДСИ, INVITRO, state clinics; ~80 spellings from a 2019-2026 record
  archive), plus the three Estonian vitamin spellings a Synlab report prints.
  CBC, biochemistry, thyroid hormones and vitamins now resolve to definite
  LOINC codes — СОЭ to 30341-2, ТТГ to 3016-3, Билирубин прямой to
  Bilirubin.direct, Витамин D (25-OH) to the D2+D3 sum code — and the
  coverage benchmark carries the panel with must-not traps (direct vs
  indirect bilirubin, the neutrophil fraction vs the absolute count, the
  thyroglobulin antibody vs the antigen).
- The cross-language identity tests ship with a clone
  (`mirobody/tests/test_cross_language_identity.py`): every spelling of an
  analyte, in every language, must answer one code. The 13 analytes that do not
  agree yet, among them `urea` landing on urea nitrogen and the Russian
  differential counts, are strict xfails, each an open fix.

### Changed

- **The symptom axis, measured on real complaints (E0).** 200 complaints
  split from real online-consultation texts (ChatMed, CC BY 4.0; English from
  symptom_to_diagnosis), each labelled by three independent model annotators
  blind to the resolver (Fleiss' kappa 0.84). On the 142 scorable symptoms the
  resolver gave no wrong code (wrong-rate 0.000; the gate is 0.03) and coded
  29, one in five: precise, and far from covering how people write. The
  labels are awaiting a human review.

- **UCUM ships with the tables that implement it.** `res/ucum/ucum-essence.xml`
  is UCUM 2.2 byte for byte, with its notice and licence; an edited copy is
  refused. A gate now holds our unit tables to it, and its first run found
  five canonical units UCUM does not define: `/HPF` and `/LPF` (UCUM and
  LOINC print `/[HPF]`, `/[LPF]`, so ours matched none of LOINC's 249 example
  units), `osmol` (UCUM's is `osm`) and `k[arb'U]/mL`. The table is 328 units,
  not 331; `k[arb'U]/L` stays because LOINC prints it. Every conversion
  factor agreed with UCUM's definitions.

- **`mirobody/res/` groups by vocabulary.** The bundle and everything that
  steers it are under `res/loinc/`, the ICPC-3 table and our surfaces onto it
  under `res/icpc3/`, the indicator catalogue and its labels under
  `res/catalog/`; `crosswalks/` is unchanged, and `dose_forms.tsv` and
  `EXTERNAL.tsv` stay at the top because they belong to no vocabulary. Against
  1.5.0 the top level went from seven files and three directories to three and
  five, and `res/README.md` now says what each file is and who opens it.
  `mirobody.bundle.BUNDLE_PATH`, `RES_DIR` and `ALIAS_SRC_DIR` are computed and
  keep working; code that hardcoded `res/fhir_loinc_bundle.tar.gz` does not.
  The Git LFS patterns in `.gitattributes` are `res/**/*.gz` now, not
  `res/*.gz`: a pattern that stops matching checks out the pointer text in
  place of the data, which presents as a corrupt bundle rather than a wrong
  path.
- **`HRV` and `心率变异性` resolve to `112429-6`, not `76643-6`.** LOINC has no
  code for heart rate variability with the algorithm unstated, so a bare "HRV"
  asserts SDNN whichever of the three is chosen; `112429-6` is the only one
  that does not also assert `SYSTEM=Heart` and, for `76643-6`, `METHOD=EKG`.
  The device catalogue already carried it, so a wearable reading and a written
  one now group into one series instead of two. `hrvRMSSD` keeps no code.
- **`总睡眠时间` resolves to `93832-4`.** Its curated row pointed at a phrase
  that resolved nowhere, so the term abstained while `睡眠时长` answered. On
  the 7,354-case evaluation: two more correct, none lost, wrong-rate unchanged
  at 0.030.
- **A reading without a unit is not coded when the unit picks the code.**
  `空腹血糖 6.1` was filed under the mg/dL code with no canonical value, and
  the series statistics left it out. Where mass and moles codes both exist it
  now waits for input (`unit:missing`); 心率 88 and 体温 38.2 still code.
- **`POST /api/data` holds a reading to the ingestion ranges too**, and its
  answer lists what it did not write, by reason (`rejected`).
- **The upload gate takes what the parsers read, and nothing else.** `.xls`,
  `.zip` and `.rar` were accepted and then failed (openpyxl opens `.xlsx` only,
  and no code opens an archive); `.tif`, `.xlsm`, `.log`, `.htm` and `.html`
  were readable and refused.
- **The agent names the file each number came off**, from the `file` column
  its query already returns.
- **The two entry crosswalk tables read in English.** `loinc_device_base.tsv`
  and `unmappable.tsv` are where a reader starts, and 136 of their rows
  carried Chinese notes. The per-vendor tables beside them are unchanged.

### Fixed

- **Deleting an account deletes it, and its sessions end.** `/user/del` had
  never deleted anything (neither statement was awaited), and a deleted
  account's JWT kept working for its 30 days: every token check (routers,
  middleware, the chat service, MCP bearer and personal URL) now asks whether
  the account still exists, and a care-circle grant from or to a deleted
  account grants nothing. Deletion needs `confirm` set to the account's email. A deleted
  address can register again: the email column's own UNIQUE, which outranked
  the partial index meant to allow it, is dropped on the next schema replay.
- **A proxy upload needs a write grant.** `POST /files/upload` did not declare
  `target_user_id`, so it was dropped and the upload filed as the caller's own.
- **Unlinking Garmin no longer answers 500 when Garmin refuses.** The link is
  removed either way; the answer says whether Garmin confirmed. Unlinking a
  provider this deployment never configured is a 400.
- **`/user/del` and `/user/update_name` without a session answer 401**, not 500.

- **`server/discover` answers in the fields the MCP SDK reads.** It sent
  `supportedProtocolVersions` and `serverInfo`; the SDK's `DiscoverResult`
  requires `supportedVersions`, so its own client rejected every discover.
- **An MCP client on 2025-11-25 can `ping`.** `resultType` went on every result,
  and the TypeScript SDK 1.30.1 rejects it on an empty one; it is sent only to
  2026-07-28 clients now, over HTTP and stdio. `initialize` over HTTP states one
  version, not a second in `_meta`.
- **`pip install 'mirobody[parse]'` and one key work outside a checkout.** The
  default config was read from the working directory only, so `mirobody parse`
  and `standardize_report` found no model anywhere else; the wheel carries it.
- **Resolver fixes from a deployment test.** 尿渗透压 and 血清渗透压 reached
  48149-9, a urine-to-serum ratio, and `serum osmolality` the calculated
  value; they answer 2695-5 and 2692-2. `Bone percentage` reached a bone
  alkaline phosphatase ratio and answers 101686-4. RMSSD spellings, which the
  trailing-abbreviation strip read as SDNN's `HRV`, refuse. `mOsm/kgH2O` and
  `osmol` normalize. The 7,354-case evaluation is unchanged (0.9158 / 218).
- **`convert_unit` converts a moles code**, and blood urea nitrogen (6299-2) is
  converted as nitrogen: it carried the whole urea molecule's mass, 2.14x off.

- **A complete catalogue no longer says it was cut.** Each catalogue row
  carries the catalogue's size, and the truncation check read it as that
  series' row count, so any catalogue of two or more answered `truncated`
  and told the model to narrow its window.

- **A symptom no longer codes as a lab analyte.** `collect.observations` sent
  every prepared row to the lexical LOINC resolver, which cannot abstain from
  a name it half recognises: a `kind=symptom` draft of 发烧 reached 153
  candidates and coded to 103717-5, Crimean-Congo hemorrhagic fever virus RNA
  in Blood. `th_concept` also takes a row for any code whose vocabulary gave
  it a name, not only the LOINC ones, so a symptom series has a standard name
  beside the words the person wrote.

## 1.5.0

② Translate is rebuilt, vocabulary and data layer together. The bundle is cut
fresh from LOINC 2.83 by one rule in one pass; every reading, whatever brought
it in, is one row of an append-only observation table with its coding beside
it, written by one module and read through one view.

Measured on 7,354 real report spellings. Over all of them coverage goes 0.963
to 0.916 and wrong-rate 0.032 to 0.030: coverage falls by construction, since
the resolver cannot answer a term whose code the cut does not carry. On the
6,992 whose expected code is inside the cut, coverage is 0.950 and wrong-rate
0.025. The other 362 expect a narrative, document or exam-finding code, or one
2.83 retired; the resolver abstains on 273 of them.

Alongside it, four things this repository said about itself that its code did
not do. Each was load-bearing: two clients were believed to depend on fields
nothing sends or reads, a picture promised a feature no endpoint implements,
and the page telling you how to start was the one page a clone did not have.

### Breaking

- **The bundle is LOINC 2.83, and half the size.** In the wheel the resolver
  data goes from 24.9 MB to 12.7, and 95.7 MB to 46.0 once unpacked; a
  `pip install mirobody` measures 68 MB on macOS, numpy included.
  `mirobody.BUNDLE_VERSION` reads `loinc-2.83+<date>-<digest>`. 63,416 of the
  99,737 ACTIVE codes, chosen by `translate_build/loinc_cut.py` rather than by
  hand: laboratory and clinical CLASSTYPE, CLASS families that never hold a
  reading dropped, narrative and document scales dropped, panels kept for the
  laboratory subclasses plus the vital-sign and personal-record ones. Rows are
  dropped, never edited; the 153 carrying a third party's copyright notice are
  dropped rather than reproduced. The members a `pip install` never opened
  (`loinc_axis.csv`, `loinc_alias_index.npz`, `fhir_dose_index.npz`,
  `loinc_demote.txt`) are gone, and `NOTICE` and `loinc_units.tsv` now ship.
- **A series key carries TIME.** The axis table gained `TIME_ASPCT`, which the
  1.4.x bundle did not have, so `series_id` is
  `loinc:COMPONENT|SYSTEM|TIME|SCALE|dim(PROPERTY)` with the third field
  filled. A spot urine protein and a 24-hour collection stop sharing one line
  on a chart, as do a heart rate and an hourly mean of one; 1,979 codes in the
  cut are `24H`. Keys written before this differ by that field — `mirobody
  recode` rewrites them and records the reason.
- **The Japanese aliases really are gone from the index.** 1.5.0's note said
  the UMLS-derived surfaces would leave with the LOINC-only re-cut; they have.
  `alias_keys.bin` is built from `Loinc.csv` and the 21 LinguisticVariants
  files alone and contains no kana. Japanese report spellings still resolve,
  through `res/resolver_overrides.tsv` — this project's own file, mapping a
  Japanese surface to an English name LOINC's index answers.
- **`mirobody/indicator/` is deleted** — 43 modules, 24,858 lines, and with it
  the `[indicator-build]` extra, `scripts/vocabulary_build.py`,
  `scripts/build_loinc_embeddings.py`, `scripts/build_runtime_index.py` and
  `docs/vocabulary-build.md`. The 2.83 bundle is cut from one LOINC release in
  one pass by `translate_build/` (~700 lines, outside `mirobody/`), so the
  passes that needed a UMLS licence, a concept graph across SNOMED CT and
  RxNorm, and a multi-GB embedding matrix have nothing left to build.
- **`resolve_with_semantic_fallback` is gone from the public API**, with the
  opt-in semantic tier behind it. It could not abstain — for an unseen term it
  returned its nearest neighbour with the confidence of a correct answer, and
  nonsense scored 0.78 where genuine names went to 0.56 — and it never ran
  anyway: the matrix was never published, so `get_index()` returned `None` in a
  wheel install and in a source tree alike, measured in both. `resolve()` and
  `resolve_reading()` are unchanged. For better recall, curate a row in
  `res/resolver_overrides.tsv`.
- **The bare-install import gate now covers the library layer**, not just the
  nine modules `indicator/` used to ship: 43 modules, each imported in a fresh
  interpreter with the extras blocked. It found nothing, which is the point —
  it was scoped to a package that no longer exists, and an empty parameter set
  reads exactly like a passing test.

- **`res/loinc_class_gated.tsv` is deleted**, with `scripts/gen_class_gate.py`
  and `scripts/build_runtime_index.py`. All 10,045 codes it gated are outside
  the 2.83 cut, so the file gated nothing; the cut does that work at build
  time, where the plan always said it belonged.

- **Apple `HeartRateVariabilitySDNN` is stored as `hrvSDNN`** (LOINC
  112429-6), no longer as the generic `hrvDatas`: five other vendors publish
  RMSSD under the same word, a different statistic, and one row would have
  averaged the two. Existing `hrvDatas` rows are untouched; new Apple imports
  land in `hrvSDNN`, and the derived `dailyAvgHrvDatas` no longer receives
  Apple data.
- **`TERMINOLOGY_VERSION` is 1.5.0.** Only a confident code is a metric's
  identity: `Metric.canonical` returns the device namespace for an unverified
  one, and `res/metrics.tsv` gains a `confidence` column.
- **`th_series_data` is retired.** `schema/30_observations.sql` creates
  `th_extraction`, `th_observation`, `th_coding_current`, `th_coding_history`,
  `th_coding_decision`, `th_coding_alias`, `th_concept`, `th_series`,
  `th_day_authority`, `th_check_result` and the view `v_observation`;
  `schema/90_retire.sql` renames the old table and its satellites
  (`th_series_dim`, `fhir_indicators`, `standard_indicators_device`) to
  `*_retired_15` and never drops them. `mirobody migrate-observations` moves
  the old rows through the new writer. `collect/readings.py`, the boot backfill,
  the indicator sync task, the `fhir_id` cache and the device registry task are
  gone with the tables they served.
- **The extraction contract is verbatim.** The file parser asks for the
  indicator name exactly as printed (never translated), the result without its
  unit, and the unit and reference range in their own fields; a printed pair
  (`120/80`) is two indicators. The model's output is frozen in
  `th_extraction` so a coding can be replayed against what was read.
- **`query_health_indicators` answers per series.** The catalogue lists series
  (`translate.series`: one axis for every cholesterol reading, in mg/dL or
  mmol/L); `indicators` accepts a series id, a LOINC code, a display name or a
  printed name; a statistic over a mixed-unit series is computed over the
  canonical values and says `mixed_units`; `change` is withheld across units.
  The semantic recall tier (an embedding of the person's own names) is
  replaced by a lexical rank over their series plus the offline resolver.
- **Corrections are rows.** The web UI's "fix this value" and "remove this
  reading" write an amendment or a retraction pointing at the old row; a
  file's date change re-files its readings as amendments; a repair batch
  retracts what it did not re-confirm. The only DELETE is the privacy path.
- **`POST /api/chat` no longer accepts `agent`, `enable_mcp`, `group_id` or
  `reference_task_id`.** They were accepted and ignored, kept for clients that
  might still send them. None does: the shipped bundle's payload is seven
  fields and none of these is among them, and no code path read one. The body
  already rejects unknown fields, so a sender now learns the field is gone
  instead of watching the value be dropped in silence.
- **One response envelope.** `utils/http.py:json_response_with_code` answered
  `{success, code, msg, data}` and omitted `data` entirely when there was none;
  `server/envelope.py` answered `{code, msg, data}` with `data` always an
  object. A client reading `data.x` had to know which router replied. `success`
  is gone, because `code == 0` says it, and `data` is always present. The
  reason recorded for keeping them apart — that the web client reads `success`
  — was wrong: its one response handler reads `code === 0 || success`, and both
  shapes always carried `code`. `apple_router.py` keeps its own shape; that one
  is the mobile client's wire.

### Added

- **The device crosswalk is a public asset.** `res/crosswalks/` gains one
  table per vendor (Apple HealthKit, Google Health Connect, Huawei, Honor,
  Samsung, Fitbit, WHOOP, Oura, Garmin, vivo, Xiaomi, Zepp, OPPO), a base
  table of 66 LOINC codes with every vendor field that means each, and
  `unmappable.tsv`, the 71 device quantities no code fits, grouped by the
  nine reasons. Every row carries a confidence and every file names the
  vendor document it was read from. `mirobody.translate.devices` loads them,
  `scripts/device_crosswalk_report.py` renders them, and
  [`docs/device-crosswalk.md`](docs/device-crosswalk.md) explains the
  normalisation traps between vendors and LOINC's own axis defects.
- `res/metrics.tsv`: 37 more device metrics carry a code (steps, the sleep
  stages, distance, floors, elevation, calories, activity intensity, body
  fat, lean mass, bone mass, daily heart-rate statistics, awakenings, sleep
  latency, and more), and ten members are new: `hrvSDNN`,
  `apneaHypopneaIndex`, `obstructiveApneaIndex`, `pulseWaveVelocity`,
  `perfusionIndex`, `walkingDoubleSupportPercentage`,
  `walkingAsymmetryPercentage`, `stairAscentSpeed`, `stairDescentSpeed`,
  `sixMinuteWalkDistance`. The Apple decoder emits the gait, perfusion and
  six-minute-walk identifiers it used to quarantine.
- A catalogue alias lets the printed unit pick the variant: glucose from a
  device that prints mmol/L codes to 15074-8, not the catalogue's mg/dL
  code. A unit that fits no sibling leaves the alias's code alone.
- Five gate invariants over the catalogue and the crosswalk: every code is
  in the axis table with a confidence, no two metrics share a code unless
  registered as one quantity at two grains, every crosswalk row names a real
  code and a real catalogue row, the Apple table says what the Apple decoder
  does, and the alias unit gate.
- `mirobody.translate`: the pure seam a reading passes through. `name_key`
  (one fold), `parse_value` (quantity / ordinal / nominal / narrative /
  absent, a number never invented), `local_day` (one implementation of "which
  day", with the zone's provenance recorded), `series_id`
  (`COMPONENT|SYSTEM|TIME|SCALE|dim(PROPERTY)`, METHOD rolled up, mass and
  molar folded), and `code()`: a confirmed alias, then the lexical resolver,
  then the scale gate; `needs-input` or `refused` with a reason otherwise.
- `collect/observations.py`: `ingest` (one transaction: freeze, fold, parse,
  place, insert, code, refresh the catalogue), `amend`, `retract`, `redate`,
  `erase`, `rebuild_series`, and the legacy-row adapter the collect layer
  still writes through. `utils.db.transaction()` runs several statements in
  one commit with a savepoint per row.
- Election writes `th_day_authority` (one row per person, series and local
  day) and records a rejected candidate in `th_check_result`.
- `observations.recode` replays the coding of every stored observation under
  the installed vocabulary, the current rules and the confirmed aliases, and
  appends a `th_coding_history` row per change with its cause
  (`recode-release`, `recode-rules`, `recode-alias`); `mirobody recode` runs
  it. `observations.confirm_alias` records what a person said a printed name
  means (or that it is not a standard item) and recodes the rows that carry
  it, so a local series merges into its standard one.
- The resolver reports what corroborated a code (`Resolution.evidence`,
  `unit_recognized`, `axes`) and refuses a code the printed unit contradicts
  (`rejected_code`); `translate.code()` stores that as `needs-input` with
  reason `unit:conflict`. Eleven printed unit spellings and the power-of-ten
  count units (`10⁴/μL`) normalize; a LOINC CLASS gate keeps radiology,
  dental and flow-cytometry codes out of lab-report answers.
- Measured on a deployment's own rows (646 file readings migrated out of
  `th_series_data`): a measure word in the name (`monocyte count`,
  `中性粒细胞计数`, `serum cystatin C`) no longer hides the analyte; a
  differential count printed as `%` finds its `/leukocytes` code; `U/mL`
  admits a tumour marker's arbitrary units, `fL` the mean cell volumes,
  `mL/min` an eGFR, `%` the distribution width; the eGFR spelled
  `mL/(min×1.73 m^2)` parses; a unit printed inside the value cell is kept
  as the printed unit, and one the tables cannot read stays unread rather
  than becoming its first readable prefix; `FT3` and `free T3` code to free
  T3 instead of T3 resin uptake; a name holding two analytes
  (`Plateletcrit (PCT)`) is `needs-input` with both codes named, not a
  refusal. `mirobody migrate-observations` reports written, coded, skipped,
  rejected and undecrypted counts.
- `translate_build/`: the LOINC 2.83 Tier-2 cut (63,391 codes) and its
  accessory tables, build-time only.
- **`docs/quickstart.md`**, the getting-started page that ships with the code.
  The README pointed at the hosted docs for this, and eleven of its links leave
  the repository. It states the three ways in — the library, the Docker stack,
  a checkout — and what each needs; every command in it was run. Two facts it
  writes down for the first time: `mirobody dev` serves the API and not the web
  client, because the built client sits outside the package, and `mirobody
  serve` finds no configuration from a `pip install`, because `config.yaml` is
  not in the wheel.

### Changed

- **`res/aliases_src/ja.tsv` is removed.** It was a UMLS-derived file
  (MSHJPN / MDRJPN) listed as a LOINC linguistic variant, and LOINC has
  none for Japanese. Two percent of its rows produced a code; on the
  7,354-case benchmark the loose file answered 51 cases correctly (organism
  and drug names) and 35 wrongly, so coverage moves 0.962 to 0.950 and the
  wrong rate 0.030 to 0.029. The Japanese laboratory names in the gate all
  still resolve. The alias index inside the bundle still carries the
  surfaces that file contributed until the LOINC-only re-cut.
  `scripts/check_wheel_data.py` forbids the file in a wheel.
- The everyday spellings of the sleep stages, skin temperature, sleep
  latency and climb resolve in English and Chinese (`深睡`, `REM sleep`,
  `皮肤温度`, `入睡潜伏期`, `floors climbed`): LOINC 2.75 names them and no
  alias table reached them.
- **`mirobody/schema/` is one file per domain.** Twenty-two numbered
  increments (`00_init_schema.sql` … `a7_…`) became nine files: prolog,
  accounts, files, observations, medications, devices, device rules, chat, and
  `90_retire.sql` for every rename and drop. Each CREATE carries its full
  column list with the `ADD COLUMN IF NOT EXISTS` upgrades beneath it. The
  catalogue a fresh database gets is unchanged, replay is idempotent, and an
  old database receiving the new chain ends in the same state (checked by
  fingerprint). One empty event-trigger function nothing used is dropped.
- **The Chinese README has an ending.** It stopped after the acknowledgements
  on an empty `<div>`: no star chart, no closing note, no copyright line. It
  ends the way the English edition does.
- **The care circle is drawn, not recorded.** `care-circle-demo.gif` (663 KB
  across both editions) is replaced by a diagram of `resolve_subject`,
  generated by `scripts/make_diagrams.py` in the same four variants as the
  C·T·A strip: two languages, two themes, 20 KB in total. Every label names
  something `user/care_circle.py` has — both `status` values accepted,
  `health_access` on the subject's own row defaulting to 0, access trimmed to
  what was asked, the raise that becomes a 403 — so the picture can be held
  against the module. The diagram deleted in 1.4.4 could not be: it promised
  "unshare a thread anytime", which no endpoint implements.

### Fixed

- **The demo seed's readings arrive coded.** The seed wrote
  `source_table="demo_seed"`, which `legacy_provenance` read back as manual, so
  its weigh-ins, steps, resting heart rate and blood pressure never reached the
  device catalogue: 6 of 2,019 readings carried a LOINC code. Upload a report
  and the same person's blood pressure became two series, `8480-6` from the
  file and `systolicPressures` from the seed, which do not merge. The seed's
  own rows are a wearable's and say so now, and its sleep rows write
  `dailyTotalSleepTime` (93832-4) rather than the uncoded `sleepDuration`
  nothing else produces. All 2,019 carry a code.
- **`deploy.sh` said "nothing is running" while three containers were up.**
  Compose starts pg and redis, then fails on mirobody, and the real cause (an
  unreachable package index, a rejected volume) is only in that container's
  log. The message now prints `compose ps` and the last 40 lines of that log.
- **A second checkout and a rootless Docker are both walls, now both
  documented.** The stack pins its subnet, so a second checkout needs a
  different one; a Docker that refuses named volumes needs bind mounts, and
  `compose.override.yaml.example` is the file to copy. Both READMEs say so at
  the deploy step, where the message finds you.
- **`vitamin B9` answered a dietary intake code.** 81066-3 is *Vitamin B9
  (Folate) intake 24 hour Estimated*, a rate on `^Patient`; a serum folate is
  2284-8, which `folate` and `叶酸` already gave. Every other vitamin and
  mineral was checked and lands on a serum code. `维生素B9` and `叶酸片` now
  resolve too.
- **Seven curated Chinese rows pointed at a phrase the index does not key.**
  `平均红细胞血红蛋白浓度` (MCHC) and `平均红细胞血红蛋白量` (MCH), both
  Simplified and Traditional, and three spellings of beta-2 glycoprotein 1.
  MCHC and MCH are on every blood count. Coverage over the 7,354 cases goes
  0.915 to 0.916 and frontier 0.496 to 0.501, with the wrong-rate unchanged.
- **`res/analyte_digit_src/` is deleted.** It was the manual overlay for
  `mirobody indicator analyte-digit`, a build command that went with
  `indicator/`; nothing in `translate_build` or the resolver reads digits, and
  the wheel already excluded it. Auditing it is what found the B9 code.
- **`LICENSE-3RD-PARTY` stopped claiming vocabularies this tree does not
  carry.** The table still listed `fhir_concept_graph.bin`, `fhir_meta.csv.gz`,
  `fhir_snomed_ct_bundle.tar.gz` and `fhir_id_map.npy`, all of which the cut
  removed and two of which the wheel gate now refuses, so the file told a
  reader they need a SNOMED CT Affiliate License and a UMLS licence to use
  this package. They are gone, the sections that cover them are marked as
  applying to 1.4.x and earlier, and `fhir_snomed_ct_bundle.NOTICE` is deleted:
  it had outlived its bundle by a release. The table now lists what ships.
- **Nineteen coded metrics had no ingestion range.** `41_device_rules.sql`
  gates a device reading's value, and the members the device crosswalk added
  (HRV SDNN's siblings, the apnea indices, pulse wave velocity, the gait
  metrics) plus every sleep total were written unchecked. Eighteen ranges
  added, `trainingLoad` exempt because a vendor score has no published scale.
  The rules are compared against the raw number, so each is written in the
  catalogue's `standard_unit`.
- **`POST /api/standardize` dates a reading by the report.** `measured_at` was
  hardcoded `None` and the write fell back to the wall clock, so a May report
  and an August one both landed on the upload minute and "latest" was
  whichever was uploaded last. Extraction reads the printed collection date
  now (`Reading.collected`), and a report that prints none still falls back to
  now.
- Three device codes were wrong and are replaced: `oxygenSaturations`
  2708-6 (a laboratory arterial blood-gas code) is 59408-5 (pulse oximetry);
  `skinTemperature` 8310-5 (core body temperature) is 61008-9 (body surface
  temperature, unverified for the wrist); `vo2Maxs` 60842-2 (oxygen
  consumption, no maximum) is 94122-9 (peak VO2 per body weight, unverified
  because wearables estimate it).
- A hyphenated component suffix is no longer stripped as an abbreviation:
  `Creatine Kinase-MB` resolves to CK-MB, not total CK; `Lactate
  Dehydrogenase-LDH1` and `Alkaline Phosphatase-BALP` likewise reach their
  own component. `Vitamin D-3` and `Complement C-3` join to the spelling the
  index knows instead of falling through to the bare stem. A printed unit may
  pick between properties of one analyte in one specimen, never move it to
  another specimen: `albumin 30 mg/24h` is refused rather than filed as
  24-hour urine albumin. On the 7,354-case benchmark three wrong answers
  became refusals and nothing else moved.
- `indicator/search.py` and `indicator/fhir/adapter.py` import on a base
  install: their `mirobody.utils` imports (aiohttp) are lazy. The adapter's
  graph expansion returns its input unexpanded when the local embedding
  matrix is absent, instead of raising on every call.
- **`mirobody doctor` on a default install says what to install.** It answered
  with a `ModuleNotFoundError` out of `utils/config/config.py`, and `cli.py`'s
  own docstring said it needed "no database and no extra". It reads the
  configuration layer, which arrives with `[app]` or `[parse]`, and it now
  checks that up front the way `serve`, `dev`, `worker` and `parse` do. A test
  fails when a command imports one of those stacks without the check.

## 1.4.4

Two stages were carrying each other's work, and both put it down. ① Collect
only collects: the indicator catalogue, the daily rollups and a second identity
implementation went to the stages that own them. ③ Agent's chat layer speaks
LangChain's names instead of a dialect invented here, and its transport is one
module rather than a class hierarchy with one implementation. The web client is
rewritten on the new vocabulary.

Nothing about the engine moved: the resolver evaluation is unchanged at 7,354
cases, coverage 0.963, wrong-rate 0.032.

### Breaking

- **The demo seeds one record and hands you four files.** The 207 KB vendored
  care-circle fixture and `demo/lab_report_2025-10-15.pdf` are deleted. The two
  sign-in accounts are renamed and are the circle now: `mom@mirobody.ai` shares
  a record with `you@mirobody.ai`, view-only, and each gets a generated year of
  device readings plus one lab panel (2,019 rows in total). Everything else
  lives in `demo/upload/` and is deliberately NOT seeded, so uploading it walks
  ① Collect and ② Translate instead of being a no-op: a PDF, a phone photo, a
  spreadsheet and a CSV, every analyte resolving to a LOINC code, and one file
  written in a second lab's vocabulary so the same code covers two spellings.
  `demo/README.md` says what each file is; `demo/generate.py` rebuilds them.
- **The Apple push endpoint speaks HealthKit.** `POST /apple/health` took a
  `FlutterHealthTypeEnum` (`HEART_RATE`) and mapped it onto the catalogue with
  its own 74-row table, while `mirobody import apple` read the same catalogue
  off HealthKit identifiers. The Flutter table described a client that no
  longer exists and is deleted: send Apple's own identifier, `startDate`/
  `endDate`, a plain `value` and `unit`. See `docs/apple-health.md`.
- **Packages moved to the stage that owns them.**
  `collect.standardize` → `mirobody.translate`; `collect.aggregate` splits
  between `translate.aggregate` and `translate.derive`;
  `collect.file_parser` → `collect.files`; `collect.apple` →
  `collect.providers.apple`; `collect.core.user` → `user.platform`; the
  scheduler and distributed lock → `mirobody.utils`. `mirobody.collect` and
  `mirobody.translate` re-export what leaves them and a contract forbids
  reaching past, so the next move costs no caller an edit.


- **A replacement agent yields `text`, not `reply`.** The block rename below
  is the plugin contract too, and the example plugin — the template a third
  party copies — was still on the old names. A plugin that stays on them is
  not an error: its answer reads as a turn that produced none.
- **The chat stream speaks LangChain's names.** `reply` / `thinking` /
  `queryTitle` / `queryArguments` / `queryDetail` / `costStatistics` / `widget`
  over one `content` field are now `text` / `reasoning` / `tool_call` /
  `tool_result` / `usage` / `interrupt`, each carrying the field
  `langchain_core.messages.content` gives it. `queryArguments` is gone: a
  `tool_call` carries its own arguments, which that block JSON-encoded a
  second time despite never being a partial delta. On a pre-1.4.4 transcript,
  where `queryTitle` carried the name alone, its contents are folded into the
  `tool_call` rather than dropped. `error` carries `message`.
  Transcripts written under the old names are renamed when they load
  (`agent.wire.blocks.upgrade`), so existing conversations still render.
- **Agent Skills are gone, and `SKILL_DIRS` with them.** The one shipped skill
  (`lab-report-walkthrough`) is part of the system prompt now. deepagents 0.7
  removed its own built-in prompt to stop competing with the caller's; a
  progressive-disclosure layer over a single document was the same competition
  one level up.
- **`agent.models.usage.cost_statistics_message` is `usage_block`**, and it
  answers a flat block of integers rather than a `costStatistics` chunk of
  strings under `content`. A consumer importing the old name gets an
  `ImportError`, which is the signal; `UsageAccumulator` is unchanged.
- **`ChatStreamRequest` is a pydantic model**, so `POST /api/chat` rejects an
  unknown field with the accepted names rather than through an `inspect`
  signature read. `ChatFileObject` is deleted (nothing constructed one) and
  `msg_id` is gone, being an alias of `question_id`.

### Added

- **A `notice` block**: the system talking to the user ("that model is not
  configured, using the default") rode the reasoning channel, where nothing
  told it apart from the model's own trace. `kernel.events.Notice` has named
  that as a defect since it was written.

### Changed

- **Four README claims were false, and are gone.** An adversarial pass over the
  rewrite checked every sentence against the code. "Four languages, one code"
  captioned a demo that shows three languages and three codes (only the
  hemoglobin pair lands on one, 718-7) — wrong since 1.4.0, and baked into the
  GIF's generator, so all four locales were regenerated. "→ FHIR R4" in the new
  diagram claimed an output nothing produces: every `resourceType` in the tree
  is mirobody READING FHIR-shaped input. "Stored verbatim" described ① Collect,
  which converts units on the way in and keeps the original when conversion
  fails; `translate/__init__.py` said the same thing and now says what the code
  does. "Cites the file behind every number" is true only of file-sourced
  readings; a device reading has no file. Also corrected: ② Translate links all
  three packages that implement it, because `translate/` is named for the stage
  but does no coding; backbone mode has no server tools, not "our data layer";
  uploaded files live in a volume, not in Postgres; a scanned page sends the
  image, not text; 326 UCUM units, not ~310.
- **The README is rewritten around C·T·A.** It said its five core claims two
  to six times each ("offline" seven times) and buried the three stages under a
  deployment section four times their length. 2,224 words to 1,605, with a new
  section that answers the question a health-data reader actually arrives with:
  what runs on your machine and what does not. The two 960×452 diagrams are
  replaced by one wide C·T·A strip that names the stages, ships light and dark,
  and is drawn for both
  editions in its own language (four files: two languages by two themes, all from
  `scripts/make_diagrams.py --check`); the care-circle diagram's four promises
  are a table in `docs/walkthrough.md`, which a diff can check and a picture
  cannot.
- **The README GIFs are re-recorded**, against the rewritten web client and the
  redesigned demo, in English and 中文: the two records side by side, a PDF
  going in and its analytes coming out coded, and the same question answered
  from two different people's files. `docs/walkthrough.md` walks all four.
- **The seams an application binds are written down** (`agent/README.md`
  §Seams), and the replacement-agent contract is spelled out on
  `registry.AbstractAgent` rather than pointing at a private function.
  `chat.turn.run` yields blocks and `chat.turn.stream` is the SSE framing over
  it, so a transport that is not SSE is five lines rather than a subclass.
- **`chat/adapters/` is one module, `chat/turn.py`.** The abstract base class
  had one abstract method, five lines of SSE framing, under 700 lines of
  pipeline a second transport would have inherited unchanged. There is one
  transport; the layer that does have a second reader is `kernel.events`.
- **The system prompt is 113 lines, from 323 plus a 68-line skill** — 19.3 KB
  to 9.9 KB, with every rule kept: `vis-chart` was specified twice and the
  response requirements three times.
- **deepagents 0.7.14** (from 0.7.5), which raises the langchain floor to 1.4.0
  and langchain-quickjs to 0.3.7. The API this repository binds is unchanged
  across the range.

### Fixed

- **The agent cited a storage key as a source.** A reading handed the model
  only `file_key`, so an answer about cholesterol named
  `web_uploads/17eaf4f6-29b0-48b9-8e88-edbee3267ea6.pdf` as where a number came
  from. `query_health_indicators` returns the document's NAME as `file` and
  shows the model that instead; `file_key` still rides in the envelope, which
  is what the web client opens the document with.
- **An extracted reading's value held its unit.** A panel printing `4.9 mmol/L`
  was stored with that whole string in `th_series_data.value`, so the
  Indicators table rendered `4.9 mmol/Lmmol/L` and nothing downstream could
  compare, average or chart the reading without parsing it first. The number
  and the unit come apart at the one write point for extracted readings
  (`collect.files.services.indicator_store.split_unit`), which is what the
  device path has always done. A value that is not a measurement keeps its
  whole self: `Negative` stays `Negative` and `120/80 mmHg` keeps `120/80`.
- **`examples/03_parse_a_lab_report.py` never parsed a file.** `parse_file` is
  async; the script called it without awaiting and died on `len()` of a
  coroutine for every path anyone gave it. Only the no-argument half worked.
- **A WebSocket upload answered in English whatever the client asked for.**
  `JwtMiddleware` is a `BaseHTTPMiddleware`, which Starlette runs for http
  scopes only, so the upload socket carried no language.
- **The agent could not read a `.docx`.** It was missing from the agent
  filesystem's copy of the extractable-extensions table, so a Word file came
  back as its zip container decoded as prose. `mirobody/documents/` is the one
  place that answers that question now, and the one place that opens a file.


- **A reopened conversation can say the turn was cut off.** The stored `end`
  block carries `finish_reason` now. The live client was told and the saved
  transcript was not, so a turn the budget ended reopened as an ordinary
  truncated answer.
- **A chat upload's `created_source_id` now names a message that exists.** With
  no `question_id` in the request the turn minted a `q_…` for the file rows and
  let `save_message` mint its own `app_…` for the message.
- **The chat layer stopped downloading every attachment for nobody.** The bytes
  were fetched, base64-ed, cached in Redis and handed to the agent, which
  documented that it ignores them: uploads reach the model through `/uploads/`.

## 1.4.3

A reading extracted from an uploaded report now carries a LOINC code, which is
the headline promise and did not hold for the main way readings arrive. Two
packages are renamed after the stage they implement, and Apple Health exports
import without the mobile app. The resolver evaluation is unmoved: 7,354 cases,
coverage 0.963, wrong-rate 0.032.

### Breaking

- **`mirobody.pulse` is `mirobody.collect`.** `pulse` was the product name this
  code was extracted from; the stage it implements is ① Collect, and 1.5.0 adds
  `translate/` beside it. 352 module paths moved. No compatibility alias: the
  import fails loudly with `ModuleNotFoundError`, which is the signal. The HTTP
  prefix `/api/v1/pulse` and the `db_config="pulse"` key are contracts, not
  paths, and do not move.
- **`mirobody.kernel.vendors` is `mirobody.kernel.decoders`.** "Vendor" and
  "provider" mean the same thing in English, so the two directory names hid a
  boundary import-linter enforces. The name was already inside the module: the
  dispatch dict is `DECODERS`. The other side keeps "provider" (505 sites, and
  `mirobody.providers` is a third-party plugin entry point).
- **`render_compact` and `render_rest` left
  `agent.tools.health_indicators_service` for `agent.tools._render`.** That
  module was both the readings tool and the other two tools' utility module, so
  the three record tools were not peers; `_base.RecordTool` now holds the
  authorization and the never-raises contract. `tools/list` publishes the same
  six tools with the same parameter counts.
- **Twenty test modules left the package.** `mirobody/tests/test_engine_coverage.py`
  is the one that ships, because the README links its score. A clone runs 33
  tests.

### Added

- **`mirobody import apple export.zip` reads the archive the Health app
  makes.** The Apple provider accepted only JSON shaped like one Flutter
  plugin's output, so a self-hosted user could not import their own data
  without running our mobile app. It needs no key, no database, no server and
  no extra. The reader streams: a measured export is 109 MB and about 446,670
  records.
- **The Apple decoder table covers what HealthKit declares**: 47 data types and
  51 metrics, including the category types whose reading is a name rather than
  a number. `record_time_ms` reads epoch milliseconds as well as Apple's own
  format. A unit is read per record, not per type, because one export holds
  `mg/dL` beside `mmol/L`.
- **`COLLECT_API_PREFIX`.** `/api/v1/pulse` is the OAuth redirect URI each
  deployment registered with Garmin, Oura and Whoop, so it cannot be renamed
  here. The default stays; a deployment that has registered nothing yet can set
  `/api/v1/collect`.

### Fixed

- **An analyte off an uploaded report had no terminology identity.**
  `GET /api/v1/health-indicators` answered `system: ""` and `code: ""` for all
  130 indicators extracted from two real checkup reports, while `mirobody
  resolve` printed the codes for the same names: `fhir_indicators` has no rows
  on a fresh deployment, the two read paths disagreed, and the fallback was
  keyed on catalogue names an extractor's free text never matches. One funnel
  answers both paths now, and it resolves from the VALUE rather than the name,
  because a report prints `Abdomen | No abnormalities seen` beside
  `ALT | 38.1 U/L` and the name alone returned 11947-9 for the first.
- **The unit was written where no reader could reach it.** The file path left
  `fhir_mapping_info` NULL and put the unit only in `comment`, which is
  encrypted; every read path selects `fhir_mapping_info ->> 'unit'`. Rows
  written before this keep an empty unit until re-uploaded.
- **The model was not handed the code it then quoted.** `system` and `code`
  reached only the `catalog` result, so asked for a reading's LOINC code the
  agent answered from memory and gave 1558-6, the [Mass/volume] glucose code,
  for a value it had just printed as 5.4 mmol/L. Every method that prints a
  value carries the identity now; `compact` hoists a constant code into one
  line, so a 200-row result pays for it once.
- **`auth_type: gcp_adc` posted `project` and `location` in every request
  body.** They derive the Vertex endpoint and are not request parameters, but
  langchain-openai moved them into `model_kwargs`. The same branch embedded the
  raw location in the URL path while normalising it for the host, so
  `location: " US "` built a 404 that named nothing. (#75)
- **A first `mirobody serve` without Postgres ended in a traceback.**
  `create_schema` opened its connection unguarded, so a database stack trace
  was the first thing a new reader saw, before the config banner. Outside
  production it now says what is wrong and starts: with Postgres unreachable
  and no keys at all, `/api/health` answers 200. Production still raises.
- **Extraction failure named providers it had not tried.** It reported "every
  configured provider returned an error" when exactly one is ever selected, and
  now names that one.

### Changed

- **The third stage is Agent, not Answer.** C·T·A named the stages
  Collect · Translate · Answer while no package was named after its stage.
  Answer would have cost 73 rename sites, Agent costs none. Both README
  editions follow, and the Chinese is written rather than translated.
- **The README no longer implies the model runs on your hardware.** Nothing
  here runs one: there is no GPU, Ollama or local-inference path in the code.
  "Offline" is scoped to the resolver, and both editions say the negative where
  the claim is made.
- **Comment style is a CI gate.** No block over eight lines, no em-dash in a
  comment or docstring (runtime strings are exempt). 1,335 em-dashes and 307
  comment lines went; both thresholds are measured against thirteen installed
  libraries rather than chosen.
- **A cross-directory import is spelled in full**, with ruff TID252 selected so
  a new one cannot land: 296 statements across 126 files. `from .sibling` is
  untouched.

## 1.4.2

The genetic tool answers like its two siblings, a `(value, unit)` pair says when
two readings are comparable, and six failures that used to be silent now say so.
Four public names leave the package — a patch number rather than a minor because
1.5.0 is spoken for by the corpus re-cut. The resolver evaluation is unmoved.

### Breaking

- **`get_genetic_data` is `query_genetic_data`, and it answers like its two
  siblings.** It was the one data tool that had not been through the 1.4.0
  tool-shell work: a hand-rolled signature instead of a declared schema, no
  care-circle `member`, no envelope, and a bespoke compact payload
  (`{"q": …, "n": …, "s": …, "_legend": …}`) the model had to learn a legend
  for. It is now the same three steps as `query_health_indicators` and
  `query_medications` — authorize, run, envelope — publishing
  `genetic_service.TOOL_SCHEMA` verbatim to the MCP and chat surfaces and
  rendering through the same `render_compact`, with the hits and their
  neighbours as ONE table (`distance` and `near` say which query a neighbour
  belongs to). The `rsid` parameter is `rsids`, an array like `indicators`,
  and a call that names none is refused rather than answered.
  What an answer says out loud, on every call: an rsID that is absent was not
  typed, and a nearby variant is near by POSITION — proximity is not linkage.
  `redirect_to_upload` is gone, and with it the branch in `mcp/service.py`
  that let any tool result replace the whole reply with "open /drive and
  upload": that redirect had one producer (this tool's no-rows path), and
  `_DATA_GATED` already hides the tool from a user with no genetic rows — so
  the only caller who could still see it was one who HAD uploaded a genotype
  file and asked about rsIDs it does not carry, where "upload your data first"
  is the wrong answer.
- **`mcp.tool.global_tools` and `global_descriptions` are gone**; the
  `get_global_tools()` / `get_global_descriptions()` accessors that already sat
  beside them are the surface now, joined by `reset_global_tools()`. They were
  module dicts that only ever grew, so one discovery leaked into the next and a
  fresh process was the only isolation. `examples/04` was reaching into the
  dicts and is the reason this is a visible break rather than an internal one.
- **`POST /vital/generate-sign-in-token` is removed.** It called
  `platform_manager.get_platform("vital")`, and no `vital` platform is
  installed — the route could only ever answer 503, behind a JWT check. The
  dead `VitalHealthRecord` model goes with it; `StandardPulseRecord` keeps its
  field set, because rows in `th_series_data` were written against it.

### Added

- **`mirobody dev` runs the server in one process with no config file.** The
  `[app]` extra and a key are still required; everything else is defaulted.
- **A personal MCP URL can be revoked.** `DELETE /personal/mcp` retires one and
  the next mint issues a fresh secret. `MCP_URL_TTL_DAYS` (default 30) replaces
  a hardcoded 365-day expiry — that URL is the whole credential, carried in a
  query path, so it reaches config files and screenshots.
- **`canonicalize(value, unit, loinc_code=...)` folds a reading to base units**
  and returns the `(value, unit)` pair. Store it beside the reading as recorded
  and two readings are comparable when their pairs agree. With a LOINC code
  `MOLAR_MASS` carries it crosses `mg/dL` ↔ `mmol/L`; without one it declines
  rather than guesses, and `%` or `mm[Hg]` comes back untouched.

### Fixed

- **A `temperature` on a Claude entry was a `TypeError`, not a setting (#72).**
  `anthropic` 1.x removed `temperature`, `top_p` and `top_k` from the messages
  API and takes no `**kwargs`, so one reaching the client failed before a
  request existed. The three are now stripped for the Anthropic families
  against the installed SDK signature, with a warning — previously they were
  only stripped when the caller asked for thinking, so the same entry worked or
  failed depending on that.
- **Vertex locations `us` and `eu` built a hostname that does not exist (#73).**
  They are multi-regional and answer on `aiplatform.<loc>.rep.googleapis.com`;
  both call sites carried only the `global` and `<region>-` forms, and one of
  them got `global` wrong too. This is the value a US-data-residency deployment
  must use, and the newest Claude and Gemini releases are often published there
  only.
- **A turn that produced no answer reported itself as a success.** Two vendors
  spent an entire output budget on `thinking` and emitted no reply text,
  finishing `stop` with no error, and the client drew an empty bubble under
  "Answer Completed". Such a turn now says so, in the caller's language, and
  reports `finish_reason: "empty"`.
- **`deploy.sh` ignored `compose.override.yaml` and reported success anyway.**
  Naming the compose file with `-f` turns off Compose's override pickup, while
  the commands the script prints for the user load it — so a host whose
  override replaces rejected named volumes got a failed `up` followed by "Up.
  Open http://localhost:18060" and exit 0. The `-f` is gone and a failed `up`
  now exits non-zero.
- **Image and Excel abstract failures logged only the exception class.** The
  PDF branch learned to log the message and the stack in 1.4.1; these two were
  left behind, so a bare `TypeError` sat next to a fallback abstract that reads
  like a success.
- **An upload logged the filename once per chunk, at INFO.** A check-up report
  is named for its subject, so a 1.5 MB file wrote the patient's name seven
  times. Both statements key on the upload session id now, and the per-chunk
  one is DEBUG.

### Changed

- **The first screen asks less of a visitor**: the opening command is
  `uvx mirobody resolve …`, which installs nothing; the demo button points at
  `/demo`, which answers over sample records with no account, where it used to
  point at a page that sent the visitor to a sign-in form; and the language
  switcher sits above the badges instead of below seven of them, for the 40% of
  readers who come to `README.zh-CN.md`. The repository also gains a social
  preview card (every share rendered GitHub's default before), `CITATION.cff`
  for the ESL-Bench paper, a code of conduct, a pull-request template, and an
  issue template for "uploaded, and no indicators came out" that asks for
  `mirobody doctor` output — seven of the eight issues outsiders have filed are
  that one failure, and it has several causes that look identical from the UI.
- **`/api/v1/pulse/theta/indicators` published an empty catalogue** and
  answered HTTP 200 while doing it: the category filter was spelled with
  underscores and the data spells those labels with spaces, so all 296
  indicators were dropped. It is the catalogue a device vendor integrates
  against; six names now select 195 of them, and a test reads the filter out of
  the source so a renamed category fails instead of emptying the route.
- **`docker compose exec mirobody python …` did not work.** The image never put
  its venv on PATH, so the command deploy.sh prints after every deploy — and
  the one the new issue template asks for five times — answered
  `python: command not found`. Also: a bind-mounted site-packages is not seeded
  from the image, so on a host that cannot use named volumes the container
  looped on `No module named pip`; `ensurepip` now runs first.
- **An unauthenticated `POST`/`DELETE /personal/mcp` is 401**, not HTTP 200
  with an error body. The envelope is unchanged and the credential never
  leaked, but a client that keys on the status code read a refusal as success.
  A care-circle refusal there is 403.
- **Seven more copies of the patient's name left the logs.** 1.4.2 moved two
  statements off the file name and left the progress callback, which fires
  about seven times per file — the "seven times" the entry was about. Those and
  six neighbours key on the upload's message id now; the PHI baseline shrinks
  608 → 604.
- **Two documented commands could not work as printed**: `examples/04` said
  `pip install mirobody` and imports the `[agent]` extra, and
  `scripts/e2e_health_data.py --user 1` always failed its PHI-canary check
  because the canary rides on the member's record, not the Demo subject — a
  permanent red for anyone who put it in CI as the document suggests.
- **The README's two megabyte figures were wrong.** A `--depth 1` clone is
  99 MB against 125 MB full, not 48 against 98; the library is 52 MB on macOS
  but ~100 MB on Linux, where numpy bundles its own BLAS. Both are named now,
  with the date they were measured. The package count, 2, is unchanged.
- **`Serum Creatinine` and `Serum Total Bilirubin` answered "Model for
  end-stage liver disease score".** Both landed on 44760-7, because the MELD
  score's long name names all three of its inputs and containment matched — so
  two different analytes MERGED onto one code and their readings into one
  series. The 中文 forms of the same trap were fixed in 1.2.x; the English ones
  were never swept, and a printed English panel writes the specimen into the
  name. Coverage is 213/213 with the two cases that now pin them; the 7,354-case
  evaluation is unmoved, which is how the pair survived — neither term is in it.
- **The gate suite is one directory: `mirobody/tests/`.** Eleven `test_*.py`
  sat in the package root and ten more beside the code they guard, which read
  like project code to anyone opening `mirobody/` for the first time. Paths
  that name them move with them — `pytest mirobody/tests/test_engine_coverage.py -s`
  still prints the published score. Nothing else changes: same 333 tests in a
  clone, same 0 test files in the wheel.
- **Each README edition argues in its own voice.** The Chinese one had become a
  sentence-for-sentence translation; both now open on the problem their own
  reader has, and `docs/testing.md` describes the suite that exists rather than
  the one that did before 1.4.0.
- **Ruff enforces six more rule families** — `B`, `ISC`, `C4`, `PIE`, `PLE`,
  `RUF100` — and `.pre-commit-config.yaml` carries ruff and `phi_lint`, the two
  gates that run in under a second. `G004`, `DTZ` and `TID252` are declined in
  `pyproject.toml` with the reason, so nobody re-litigates them.
- **A credential slice left the logs.** `providers/platform/database_service.py`
  logged the first 20 characters of a stored AES-GCM ciphertext on an
  `InvalidTag`; it is `secret_fingerprint` now, the same digest handle the OAuth
  paths use. The PHI baseline shrinks 616 → 608.

## 1.4.1

One key, every surface — decided in YAML, not in Python; and the failures that
used to be silent, said out loud. No answer changes: the resolver evaluation is
untouched.

### Breaking

- **`<PREFIX>_MODEL`, `<PREFIX>_VISION_MODEL` and `<PREFIX>_EMBEDDING_MODEL` are
  no longer read.** They chose a model per KEY, which presupposed a model table
  in Python to override. A model belongs to a `MODELS` entry now, and a
  surface's choice to `UTILS_VISION_MODEL` / `UTILS_TEXT_MODEL` /
  `UTILS_EMBEDDING_MODEL`. Setting one gets a WARNING naming where its value
  goes. `<PREFIX>_BASE_URL` stays, and now reaches chat entries too.
- **`PROVIDERS` is `MODELS`, `DEFAULT_PROVIDER` is `DEFAULT_MODEL`,
  `EMBEDDING_PROVIDER` is `UTILS_EMBEDDING_MODEL`.** In this project a
  *provider* is a device (`PROVIDER_DIRS`); the model table had borrowed the
  word. Old spellings are aliased at load time with one WARNING. `EMBEDDING_MODELS`
  is gone — an embedding model is a `MODELS` entry tagged with the vector-column
  family it writes, and a family name still resolves (`UTILS_EMBEDDING_MODEL: qwen`).
- **The Gemini SDK path is gone from the EXTRACTION surfaces**, which use the
  OpenAI-compatible endpoint like every other vendor; PDFs are rendered page by
  page there, since no compatibility endpoint takes a PDF part. The embedding
  entry stays on the REST API, the only one that takes `output_dimensionality`.
  `AIConfig`, `VisionProviderConfig`, `gemini_file_extract` and the
  doubao/zhipu/moonshot tier go with it (no caller, an SDK never installed).
  Chat entries may still be `google-genai` / `anthropic` / `google_anthropic_vertex`,
  and the shipped `gemini-flash` and `claude` are — each for a reason under Fixed.
- **`resolve_embedding_provider()` answers `""` with no usable key** rather than
  `"openrouter"`; the vector-column resolvers raise the sentence that fixes it
  instead of a 401 from a gateway nobody chose.
- **The `mirobody_pgsql` pull provider is removed.** It copied readings from a
  second PostgreSQL — a migration tool for one deployment, shipped as a device.
- **Firebase login is removed.** The seven `FIREBASE_*` settings, the web-config
  keys and the `/__/` helper routes are gone. Google and Apple sign-in stay,
  verified server-side against `GOOGLE_CLIENT_ID` and the `APPLE_*` keys. A web
  client still getting its tokens through Firebase shows neither button until it
  moves to Google Identity Services / Sign in with Apple JS.
- **Audio uploads are no longer accepted.** The handler was a stub — speech-to-text
  was never wired, so every audio file stored bytes and produced an empty summary.
  `tinytag` leaves `[parse]`. Stored objects still serve.

### Fixed

- **A `DEEPSEEK_API_KEY`-only deployment uploaded reports into silence**
  ([#68](https://github.com/thetahealth/mirobody/issues/68)). Five Python tables
  decided which provider a surface used; one knew the key and four did not, and
  whether a provider could read an image was recorded nowhere.

  Every such decision is in [`config.llm.yaml`](config.llm.yaml) now: `MODELS` is
  one table of entries (`llm_type`, `api_key` NAME, `base_url`, `model`,
  `supports_image`/`supports_pdf`, `response_format`, `reasoning_effort`, `chat`,
  `embedding`, `extra_body`), the picker lists entries whose key is present with
  the first as default, and the three `UTILS_*_MODEL` keys name what each surface
  may use — a list, so any ONE of six keys runs everything. Utility entries
  (`*-utils`, `chat: false`) are multimodal with thinking off: a text-only model
  on the vision surface is exactly #68. Python holds no model name;
  `test_one_key_defaults.py` pins the table to the entries below it.

- **Six keys now, and the three that only looked like they worked.**
  `ANTHROPIC_API_KEY` joins as the sixth. Measured against each live vendor:

  * `OPENROUTER_API_KEY`, the recommended key, could not read a report —
    `reasoning: {enabled: false}` answers `400 Reasoning is mandatory for this
    endpoint`. Now `{effort: minimal, exclude: true}`.
  * `OPENAI_API_KEY` could not call a tool — `gpt-5.6-terra` needs
    `reasoning_effort: none`, and with reasoning on it also rejects `temperature`.
  * `GEMINI_API_KEY` left the picker empty while `doctor` called chat healthy:
    the router knew the vendor's key aliases and the agent's resolver did not.

- **Anthropic uses the vendor's own API, not the compatibility layer.** There
  `response_format: {"type": "json_object"}` is REFUSED (400, "Input should be
  'json_schema'" — the compatibility page says it is ignored, and it is not), and
  a schema is taken only in OpenAI strict mode, which our extraction schemas do
  not carry. The native API constrains decoding with `output_config.format`, so
  the answer IS the document. An entry's `response_format`
  (`json_schema`|`json_object`|`none`) replaces the old boolean, because "what
  this endpoint takes" turned out to be three answers.

- **Every PDF uploaded through the web client extracted nothing, on every key.**
  The WebSocket upload buffers chunks into a `bytearray` and pypdfium2 refuses
  it, so the text layer came back empty and every model call after it was handed
  an empty string — while the upload reported success. `extract_text` normalises
  at the door, the one place every document kind passes through.

- **What an entry declares is now what gets sent.** `openai-utils` declared
  `reasoning_effort: none` and `RouteSpec` had no such field, so an
  `OPENAI_API_KEY`-only deployment extracted zero indicators. `unread_entry_keys()`
  now names any entry key no code path consumes, at boot — the class, not the
  instance.

- **Anthropic extraction returned nothing on a fresh install.** `anthropic` 1.x
  removed `temperature`/`top_p`/`top_k` and the floor was uncapped, so every call
  raised `TypeError`. The backend reads what the installed SDK's signature
  accepts and drops the rest. Behind it: the blocking call refuses a `max_tokens`
  large enough for a long report (claude-haiku-4-5 — 20000 passes, 32000 raises),
  and extraction asks for 32000, so every request streams. Floors are
  `anthropic>=1.5` and `langchain-google-genai>=4.4.0`, uncapped.

- **A `GEMINI_API_KEY` agent could not finish one tool call.** Gemini 3.x attaches
  a `thought_signature` to every function call and requires it back verbatim; the
  compatibility endpoint cannot carry it, and no switch on that path recovers it.
  `gemini-flash` is `llm_type: google-genai` — the one chat entry that is not
  OpenAI-compatible. Extraction is unaffected: one call, no second turn.

- **A PDF attached to a question 400'd, on the default chat model of the
  recommended key.** `read_file` delivers it inside a `ToolMessage`, and whether
  that is accepted is a property of the TRANSPORT: OpenRouter answers `400 tool
  messages must include a non-empty string tool_call_id`, OpenAI `400 Invalid
  value: 'file'` — both for models that genuinely read PDFs over their own vendor
  API. The transport decides now, and a profile may only narrow, never widen:
  that field has three origins and two describe the model. On an
  OpenAI-compatible endpoint a PDF is served as extracted text, which works.

- **Zero indicators now says why.** Four states rendered identically: no provider
  configured; a provider that failed every call; an extraction that raised; a
  document with genuinely none. The first three now mark the file failed with the
  sentence that fixes it — the third used to be written `complete` with
  `error: ""`, under a placeholder abstract reading "uploaded successfully".
  Underneath, the vision path caught every exception and returned `""`, so a
  `400 This model does not support image` looked exactly like a blank page.
  Selection happens once; a call that then fails is a failure, not a reason to
  try the next entry. Server and worker log one WARNING per surface without a
  provider, and an ERROR when there is none. The files API exposes the row's
  `error`, which it had withheld while the fix sat in the database.

- **The indicator sync sweep died without an embedding key.** `embed()` raises on
  a misconfigured `UTILS_EMBEDDING_MODEL` — correct for a direct caller — and the
  sweep let it reach the consumer loop, so an Anthropic- or DeepSeek-only
  deployment saw a traceback per signal instead of the documented fallback. The
  step is skipped with one warning and the sweep finishes.

- **The agent told users to re-upload a report it could see.** The prompt said
  `/uploads/` holds "the file I just uploaded", but that mount is only the
  current message's attachments; a Data-page upload lands in `/library/`.

- **An entry's thinking configuration was overwritten**
  ([#70](https://github.com/thetahealth/mirobody/issues/70)).
  `_vertex_anthropic_kwargs` assigned `model_kwargs["thinking"]` unconditionally,
  so an entry declaring the adaptive shape for Claude Opus 4.7+ had it replaced
  by a budget shape those models reject. On the OpenAI path an entry carrying a
  `reasoning` dict also received `reasoning_effort`, which `Responses.create()`
  rejects before any request. What an entry declares now stands.

- **The Indicators tab listed nothing, against a healthy endpoint**
  ([#62](https://github.com/thetahealth/mirobody/issues/62)). The shipped bundle
  predated the route's reshape and read keys it never sends. Three reads were
  wrong, not the one reported — the list, the readings drawer, and the
  **per-reading edit and delete buttons**, whose key is `row_id` where the client
  looked for `id`, so owner-only correction had disappeared from every row.
  Client-side only. `test_indicator_contract.py` pins the key sets here.

- **`./deploy.sh` picked a Docker mirror by asking the wrong process.** The probe
  was a `curl` from the shell, which has `http_proxy`; the daemon that pulls does
  not inherit it, and the probe hit the website rather than the registry. It pulls
  the smallest real image through the daemon now. Separately, `ENV` and the two
  encryption keys were written only into a `.env` the script created itself —
  dropping in one that holds just an API key left every boot missing them.

- **Two gates that were missing, both key-free and on every PR.**
  `test_upload_smoke.py` puts a real PDF through the real upload path;
  `test_file_block_transport.py` pins the transport rule in both directions.
  Three defects above were invisible for a release because nothing did this.

### Changed

- **The bundled web client is half its size**, 7.0 MB in 59 files to 3.7 MB in 42.
  The Vite legacy plugin emitted a second transpiled copy of every bundle for
  browsers that could not render the app anyway: it transpiles JavaScript only,
  and the stylesheet needs `@property`, `color-mix()`, `@layer` and `oklch()` —
  Tailwind v4's floor of Chrome 111 / Safari 16.4 / Firefox 128. Those targets
  were getting a working script and an unstyled page. Nothing changes for a
  browser that runs the app today; the floor is written down in `browserslist`
  and [`docs/frontend.md`](docs/frontend.md).

- **A `git clone` is half the size.** Deleting code does not shrink a repository —
  every blob stays in the pack. What a clone pays is 29 MB of git objects plus
  69 MB of Git LFS, and the LFS half is the slow one. Three LFS files no runtime
  reads (`scripts/check_wheel_data.py` has forbidden all three since 1.3.0) are
  release assets now, listed with checksums in
  [`mirobody/res/EXTERNAL.tsv`](mirobody/res/EXTERNAL.tsv) and fetched by
  `scripts/fetch_data.sh`, which `./deploy.sh` and CI call. This works without
  rewriting history, because git-lfs only fetches the checked-out commit's
  objects: with `--depth 1` a clone goes from **~98 MB to ~48 MB**. Semantic
  indicator search degrades to the lexical index when the concept graph is
  absent, exactly as it already did on a `pip install`.

- **The configuration is split by concern.** `config.yaml` keeps what the
  containers wire; `config.llm.yaml` is the file to open; `config.devices.yaml`
  holds Garmin/Oura/Whoop and the mobile sign-in block. An `INCLUDE` list at the
  top of `config.yaml` names them, and they load before your `config.{ENV}.yaml`.
  Gone with the move: `FRONTIERX_*`, `JINA_API_KEY`, a duplicate
  `DASHSCOPE_API_KEY`, and the `*_API_KEY: ""` lines that read as "put the key
  here" when the key goes in `.env`.

- **`.env` is where the key goes, and the boot log answers whether it worked.**
  `./deploy.sh` writes the key names into `.env` and no longer lists them in the
  generated overlay — there were two places to put a key, and #68's reporter
  chose the other. The boot banner ends with the table `mirobody doctor` prints:
  what each surface selected, and the fix where one has nothing.

- Model ids verified against each vendor's live catalogue on 2026-09-10:
  `gemini-3.8-flash`, `gpt-5.6-terra`, `anthropic/claude-sonnet-5`,
  `qwen3.8-flash`, `deepseek-flash`, `claude-haiku-4-5`. Network wording names
  the condition (openrouter.ai unreachable), never a region.

- **A dead-code sweep**: 52 files, +245 / −1,978 lines. Everything with zero
  callers here, downstream and in the tests — `utils/s3.py`, `utils/truncate.py`
  and with it the `tiktoken` dependency, `utils/data.py`, the sync
  PostgreSQL/Redis paths, the storage backends' `get_file_info`, the scheduler's
  unwired stop/status methods, and a dozen pulse service methods.

## 1.4.0

**One framework, three installs.** The pure rules live in `mirobody.kernel`;
the agent harness, the document reader and the utilities are libraries a
consumer imports; the server here is one consumer of them. A reading's day is
decided once, at write time; three surfaces read through one tool per data
class.

### Breaking

- **`query_health_indicators` keeps its name, loses five parameters, and
  medications get `query_medications`.** One tool per data class, every
  parameter applicable to every call: readings
  (`keywords | indicators, start, end, resolution, aggregate, limit, member` —
  eight), medications (`view=plan|log|history, keywords, start, end, member` —
  five), genetics. A draft of this release had folded medications into the
  readings tool behind a `kind` switch: seven of thirteen parameters were then
  invalid for one kind and every misuse cost a refusal round-trip, while the
  one promised benefit — both classes in one call — was never real, because
  `kind` was single-valued. Parameter changes to the readings tool:
  `start_time`/`end_time` → `start`/`end`; `aggregate="day|week|month"` →
  `resolution=` (and `stats` honours it: at `day` it averages DAYS); new
  `aggregate="latest"` and `member`; gone: `panel` (a panel is its member
  names), `exclude` (the catalogue is the second round), `order` (a baseline
  is `aggregate=stats`: `first`/`first_date`), `source` (rows carry theirs).
  The schema is `kernel.query.TOOL_SCHEMA` published verbatim to the agent and
  to MCP; an unknown parameter is a structured refusal by name. `tools/list`
  hides each data tool from a user who has none of that data.
  `GET /api/v1/health-indicators` gains `resolution` and narrows `aggregate`
  to `none|stats|latest`.
- **A comma no longer splits a list element.** `["1,25-Dihydroxyvitamin D"]`
  is one name; a bare string the model composed (`"LDL, HDL"`) still splits.
- **Import paths.** The pure modules are `mirobody.kernel.*` (`metrics`,
  `series`, `quality`, `overlay`, `meds`, `query`, `tools`, `ops`, `connect`,
  `sink`, `events`, `evidence`, `memory`, `vendors/`); `from mirobody import
  series` is `from mirobody.kernel import series`. The vocabulary layer
  (`engine`, `units`, `lexical`) stays where it was.
- **Agent config keys lose `_DEEP`:** `PROVIDERS`, `PROMPTS`, `ALLOWED_TOOLS`,
  `DISALLOWED_TOOLS`, `DEFAULT_PROVIDER`. **The old spelling still works** —
  it is renamed onto the new one as each config file merges, and says so once
  in the log. The alias is deliberate rather than a shim: the failure without
  it was silent, because the shipped `config.yaml` declares four of these
  itself, so a 1.3.x overlay carrying only `PROVIDERS_DEEP` was shadowed by
  the default and the agent booted with zero providers and an empty
  `/api/models`, with nothing to point at. Renaming at LOAD time — not as a
  read-time fallback, which the shipped default would have pre-empted — keeps
  ordinary layering: a later file's old spelling still overrides an earlier
  file's new one, and the environment variables alias the same way.
  `PRIVATE_AGENT_DIRS` and `MCP_RESOURCE_DIRS` are gone, and so are
  `HEARTBEAT_INTERVAL` / `HEARTBEAT_COUNTER_THRESHOLD`; those four are NOT
  aliased (the heartbeat's replacement has different semantics, and the
  directory keys have no successor) but a config that still carries one is
  named in the log instead of ignored in silence.
- **`/api/models` returns bare provider names**, `/api/prompts` returns
  `{"system": [...]}`, the chat request's `agent` field is ignored. Removed:
  `/api/agents`, `/api/providers`, `/api/user/prompt*`, `/api/user/mcp*`. The
  shipped web client calls none of them; `POST /personal/mcp` and `/mcp` are
  unchanged.
- **Provider contract.** `Provider.format_data(fmt_input)` is the one method
  (`.context` + `.payload`; `format_data_v2` gone); `_validate_credentials(
  credentials)` is the one credential hook, and `POST /{platform}/token` now
  actually calls it. `format_data` no longer returns medications.
- **The chat heartbeat:** `HEARTBEAT_INTERVAL` × `HEARTBEAT_COUNTER_THRESHOLD`
  (first ping after 40 s) is replaced by `SSE_HEARTBEAT_SECONDS` (default 8,
  `0` disables), fired on silence.
- **`eval/run_eval.py` is `benchmarks/run_eval.py`.** Tests moved from the
  package to `tests/` at the repo root, mirroring it; the wheel build fails if
  a test file reappears inside the package.
- **Where things live.** `mirobody/agent/` was 24 flat modules; the ones that
  answer one question together are now packages — `agent/models/` (build a chat
  model, read its messages, count its tokens), `agent/filesystem/` (the virtual
  filesystem: the backends, naming, upload-time preparation), `agent/wire/`
  (LangGraph's stream → what a client renders). `attachments.py` folded into
  `prompt.py` (both are text the harness writes for the model), `filetype.py`
  into `filesystem/naming.py`, and `cache_config.py` is gone — four of its five constants
  had no reader. The `HealthQuery` implementation left `agent/tools/`, where
  every other file is a tool the MCP loader publishes, for `mirobody/collect/
  query.py`, beside `readings.py`, the one WRITER of the table it reads.
- **The artifact carries only what an install can run.** Five modules were
  shipping that raise on import from a wheel: `indicator/main.py` (it imports
  the two pruned build subtrees), `fhir/bridge.py` and `fhir/siblings.py`
  (polars, which only `[indicator-build]` provides), and `fhir/adapter.py` +
  `fhir/inspect.py` (they imported the pruned `embeddings/`). The last one
  mattered at runtime: `pulse/query.py` reaches `FhirAdapter` for semantic
  recall inside a broad `except`, so on a pip install the semantic tier failed
  at import and fell back to lexical without saying so. Fixed by moving the
  READER out of the build tree — `fhir/embeddings/local.py` is
  `fhir/index.py`, the same split `mirobody/_bundle.py` records for the
  tarball and stopped one module short — and by pruning the build CLI and its
  passes from the wheel and sdist. The indicator package now ships nine
  files, all of them importable, instead of twenty of which five were not.
  Also pruned: `fhir/loinc_lookups.py` (98 KB of generated LOINC Part tables
  that nothing imports) and the loose `res/analyte_digit_src/` build input.
  Dead code removed with it: `common.MappingRow`, `FhirAdapter._resolve_local`,
  and `resolve/axis.axis_rerank_bonus` with its weight table — a documented
  soft per-axis bonus that `git log -S` shows never had a caller in its
  history, while the adapter applies the hard-argmax bonus inline.
- **One parser for a bundle member that is a code list.** `loinc_skip.txt` was
  parsed in three places — the resolver's skip set, the semantic tier's, and
  the embedding index's mask builder — and the third did not drop `#` comment
  lines, so a commented entry would have reached `code_to_int` and raised.
  The member carries no comments today, which is why nothing caught it.
  `_bundle.read_code_list` is the one reader; each caller keeps its own shape.
- **The vocabulary build CLI is `scripts/vocabulary_build.py`.** It was
  `python -m mirobody.indicator`, which made the entry point of a build
  toolchain into library code — it shipped in every wheel while importing the
  subtrees the wheel prunes, so the documented command raised
  `ModuleNotFoundError` on any published install. It joins the three sibling
  passes already at the repo root, for the reason `benchmarks/run_eval.py`
  moved there earlier in this release. Each subcommand now imports its own pass
  on dispatch: `--help` and the offline `normalize` run without the build
  dependencies, and a missing one is reported against the pass that needs it
  (`siblings: needs polars`) instead of failing at start-up. Verified by
  installing the wheel into a clean virtualenv and running the README's
  documented commands against it.
- **Documentation moved to where its rule says it goes.** The second half of
  `mirobody/indicator/README.md` was a 446-line manual for rebuilding the
  terminology bundles from raw UMLS / SNOMED CT / LOINC / RxNorm releases —
  contributor documentation shipping to every install, against this
  repository's own convention that a package README is short and long-form
  guides live in `docs/`. It is `docs/vocabulary-build.md`.
  The section documenting `mirobody/units/` went to that package, which had no
  README, and the architecture block was three releases stale: it listed
  `lexical.py`, `zh_fold.py`, `value_scale.py` and `fhir/units/` inside the
  package, all of which moved to the package root in 1.3.0.
  `mirobody/indicator/requirements.txt` is gone — a second, incomplete
  declaration of the `indicator-build` extra that nothing read.
- **Authentication is `mirobody/user/auth/`.** Seven modules and about three
  thousand lines of sign-in mechanics (tokens, emailed codes, Apple, Google,
  Firebase, passkeys, the OAuth flow) sat beside the identity records under a
  package whose one-line description was "identity and the care circle".
  `user_service.py` is the seam that picks a validator and lands an account.
- **The demo fixture left the package.** `care_circle_demo.json.gz` and the lab
  report it asks you to upload are the repo-root `demo/`, beside `frontend/`
  and for the same reason: the application is `git clone && ./deploy.sh`, so
  230 KB of synthetic data was dead weight in every LIBRARY install.
  `mirobody/demo/__init__.py` is `mirobody/server/demo.py`, next to the
  bootstrap that calls it; `DEMO_DATA_DIR` overrides the location and a
  deployment with no fixture logs and starts anyway.

### Added

- **Three installs.** `[parse]` reads documents; `[agent]` is the harness as a
  library — middleware, virtual-filesystem backends, Postgres checkpointer,
  model-client factory, `hitl`, prompt renderer, the tool surface — with no
  HTTP server; `[app]` is both plus the server. `mirobody.utils` resolves its
  re-exports lazily (PEP 562), so a leaf helper imports alone.
- **`mirobody.kernel`**, with `__init__` drawing the stage → module map.
  New in it: `meds` (plans, scheduled doses by `(plan, local_date, slot)`,
  taken/skipped events, adherence, a small dose grammar, FHIR readers, and the
  `query_medications` contract with its three pure row projections; storage
  and terminology are ports), `overlay` (a correction is a layer applied at
  read time, never a rewrite), `vendors` (Garmin/WHOOP/Oura decoders as pure
  functions with shipped samples; `open_wearables` with a 93-row crosswalk),
  `connect`/`sink`/`ops`/`tools`/`query`/`events`/`evidence`/`memory`
  (contracts with the reference server as first consumer). Five
  body-composition metrics join the catalogue: 305 members.
- **`mirobody.documents`.** `detect.kind` by extension, content type and
  bytes; `extract.extract_text` by kind — PDF text layer page by page with
  ONLY scanned pages OCR'd (injected `Ocr`, concurrent), images downscaled
  then OCR'd, workbooks as markdown under a row budget, Word/PowerPoint as
  markdown, text through the encodings reports are saved in. `pipeline.py` is
  the two-phase upload (store, answer, then extract → sidecar → mine → status
  `pending|ok|empty_text|partial|failed`) with every product decision a
  `Ports` port. `engine.parse_file` extracts text first, so a born-digital
  report needs a text model key only.
- **`mirobody.agent` as a library:** `harness.assemble` (both halves of the
  no-subagent configuration, resolved for THIS model instance; read-only
  mounts; the middleware stack in order), `events_bridge` (LangGraph stream →
  `kernel.events`; every parallel tool result is reported, reasoning reaches
  `thinking`), `clients.build_chat_model` for every provider family
  (OpenAI-compatible with reasoning capture, Azure WIF, Claude on Vertex with
  cache breakpoint and thinking budget, Gemini on Vertex or AI Studio),
  `messages`, `usage.UsageAccumulator` (`costStatistics` gains
  `thought_tokens`, drops `cache_creation_tokens`), `document_backend`, `filesystem.naming`.
- **`mirobody.utils`:** `sse` (silence-triggered keepalive, `sse_headers`),
  `net` (`assert_public_url` judges every resolved address and every redirect
  hop; `fetch_bounded`), `llm_output` (sentinel and wrapper stripping, tolerant
  JSON), `prompts` (one `StrictUndefined` Jinja environment),
  `db.use_engines` (engine by injection), `log.user_tag` (keyed pseudonym).
- **`mirobody.testing`:** `phi_lint` (log statements carry ids, counts and
  type names only, with a shrink-only baseline), `prompts.lint_prompt`,
  `samples`, `contracts.check_sink`, `golden`, `coverage` (what a connector
  carries, generated from its decode table).
- **Plugins by `pip install`:** entry points `mirobody.providers`,
  `mirobody.tools`, `mirobody.agents` beside the directory keys; example in
  `examples/mirobody_example_plugin/`.
- **The day columns** (`schema/a4_series_data_day_authority.sql`):
  `local_date`, `series_key`, `source_class`, `fingerprint`, `elected` derived
  at write time through the metric's own window; `pulse/backfill.py` fills
  history at boot; an unfilled row reports `window_semantics` instead of
  pretending. **Write-side election** (`pulse/aggregate/election.py`): measurer
  > profile echo > coverage > measurement instant > deployment priority.
- **Medication storage** (`schema/a5_medications.sql`, `pulse/meds/`); Apple
  clinical records import medications. Provisional; see `docs/medications.md`.
- **Retry governance:** a call whose `(tool, normalised arguments)` already
  failed unrecoverably is refused; a per-turn cap removes the data tool rather
  than ending the turn.
- **The pull loop backs off:** three authorization failures expire a
  credential, each costs a cooldown.
- **`<PROVIDER>_MODEL`** and **`<PROVIDER>_EMBEDDING_MODEL`** per provider;
  `<PROVIDER>_BASE_URL` now reaches vision and structured extraction too
  ([#52](https://github.com/thetahealth/mirobody/issues/52)).
- **Readings know where their date came from**
  ([#53](https://github.com/thetahealth/mirobody/issues/53)): `report_date`,
  `date_source`, `date_confirmed` on file rows; `POST
  /api/v1/health-indicators/file-date` re-files one file's readings; the date
  is probed first and pushed as `report_date_detected` on the upload socket;
  in chat the agent asks with the new `ask_user` interrupt (agent-only, not on
  MCP).
- **Backup and restore documented** (`docs/backup-restore.md`, `shell/backup.sh`).
  Docs: `docs/pipeline.md`, `docs/answers.md`, `docs/medications.md`, README
  acknowledgements in four languages.

### Changed

- **Ten dependencies gone, about 470 MB less in a fresh install:**
  `langchain_community`, `pypdf`, `rarfile`, `py7zr` (declared, never
  imported); `langchain-google-vertexai` + `google-cloud-aiplatform` (171 MB;
  `init_chat_model` names the package a deployment configuring Vertex must
  install); `langchain-anthropic` (deepagents requires it); `mutagen`,
  `httpx`, `pytz`, `pdfplumber` (a second library for a job one already does);
  `pandas` (68 MB for two functions — `openpyxl` reads `.xlsx` directly).
- **One writer for `th_series_data`** (`pulse/readings.py:upsert_readings`,
  with the four collision policies named) and **the quality gate runs on every
  row**: impossible spans, future starts, non-finite numbers and percentages
  outside 0–100 are rejected, counted by reason code.
- **`kernel/query.compact`** is the one table renderer (columns inferred,
  containers summarised, 500-character cells, `empty=`).
- **The system prompt renders strictly:** a missing variable is the error the
  client sees, not a raw template sent to the model.
- **`evidence` and `memory` returned to the kernel** for the first consumer's
  insight detector and profile watermark (`mirobody:rewritten-at=`).
- **`/mirobody.json` emits every flag the web client reads** — mobile sources,
  `MCP` in new features, API config derived from what is installed; before,
  the device-provider UI was invisible on every deployment.
- **One response envelope** (`server/envelope.py`), **module loggers
  everywhere** (no emoji), and **a ruff gate** in CI with a narrow rule set.

### Fixed

- **Health data reached the logs:** the MCP handler logged the first 100
  characters of every result; the chat path logged tool arguments and results
  and streamed raw driver exceptions (which quote bound parameters). Logs now
  carry ids, counts and type names; clients get `client_safe_error`;
  `PHIPolicy` is on the root logger and `phi_baseline.txt` can only shrink.
- **`LIKE '%sleep%'` decided a reading's day:** it re-anchored 58 vendor-dated
  daily metrics by a day and missed `napDuration`. The catalogue's `window`
  decides. Note: the next aggregation writes those 58 metrics a day later than
  the last one did.
- **`vo2Maxs` declared `L/min/kg`** (unparseable, 1000× out); it is
  `mL/min/kg`. Stored values were always mL/min/kg.
- **A FHIR resource id was a cross-person medication plan id;** two people
  importing from one clinic collided. `plan_id_for(subject, record, concept)`.
  A dosage carrying only `Dosage.text` produced no schedule; it is parsed.
- **WHOOP calories ×4.184 instead of ÷; zone minutes ÷ 1/60000 instead of
  ÷ 60000.** Garmin sleep stages decoded to names no catalogue entry matched.
- **The chat model saw `Any | None` for every tool argument;** the MCP
  `inputSchema` is passed through, so `aggregate: none` fails validation. A
  tool taking `**kwargs` had every argument dropped. Three helper methods of a
  tool class were published as MCP tools (`__tools__` allow-list).
- **`eval` could not reach the data** (no `ptc`); the read-only tool is
  `tools.query_health_indicators` inside the REPL, with a per-eval budget. The
  prompt named two tools that no longer existed and a limit the runtime did
  not enforce; `tests/test_prompts.py` fails the build on either.
- **A day query padded its window a day either side;** it is an equality on
  `local_date`. Keyword recall ran the vector search first; the lexical rank
  over the person's own catalogue runs first. A window the caller did not ask
  for was reported as if the rows came from it.
- **A `tools` node running several calls in parallel reported only the last
  result.** `apple_router` sent `cdaData` as a list while `format_data`
  expected a dict; both shapes read.
- **The Volcengine tier had never run** (vendor SDK not a base dependency); it
  uses the OpenAI-compatible client like every other provider. An
  `ANTHROPIC_API_KEY`-only deployment got silence from the utility helpers;
  `claude` left the auto-selection list.
- **`GET /api/data` without a filter returned 500** (an untyped NULL bind).
- **CI's full suite had been the minimal suite** — both workflows installed a
  removed extra; it is `'.[app,test]'`.

### Removed

- **The ChatGPT Apps widgets and the MCP `resources` capability**
  (`agent/resources/`, `mcp/resource.py`, `MCP_RESOURCE_DIRS`): no tool ever
  pointed at them, and `resources/read` templated the caller's JWT into HTML.
- **Per-user prompt additions and the per-user MCP-server store**
  (`user_agent_prompt`, `user_mcp_config`): nothing in the client wrote them,
  nothing read them. The system prompt has one source, `PROMPTS`.
- **`BaseAgent` and the provider-native loops** (~1,500 lines, off by
  default); `DeepAgent` is `MirobodyAgent`, `agent/deep/` and `agent/utils/`
  are folded into `agent/`, `chat/agent.py` is `agent/registry.py` (the first
  class found is THE agent; `AGENT_DIRS` replaces, never adds),
  `chat/user_profile.py` is `user/profile.py`, `deep.jinja` is
  `mirobody.jinja`, the persona is `AGENT_NAME`.
- **`volcengine-python-sdk[ark]`** (245 MB for one call `openai` makes) and
  the dead LLM-config surface around it.
- **Dead code from the Vital era and the v1/v2 migration:** `pulse/core/
  constants.py` and `models.py` types nothing imported, the three-level
  database-service hierarchy, a 140-line magic-byte sniffer, the
  `pull_from_vendor_api_optimized` hook no provider defined.

## 1.3.0

**`pip install mirobody` is a library:** 2 packages and 52 MB instead of 93
and 245 MB. Document parsing is `mirobody[parse]`; the server is
`mirobody[app]`. `[agents]`, `[server]` and `[cn]` are removed — all three
map to `[app]`.

### Changed

- Base dependencies are `["numpy"]`. `mcp>=2.0.0` in base had made the
  package uninstallable beside `langchain-mcp-adapters` (`mcp<2`); it moved to
  `[app]`.
- `mirobody parse` checks for its extra up front and prints the pip command.
- The vocabulary layer (`units`, `lexical`, `value_scale`, `zh_fold`) moved
  from `indicator.fhir.*` to the package root.

### Added

- `mirobody.bundle` — the stable build-time surface over the LOINC axis
  table and alias sources (`load_axis`, `read_member`, `bundle_version`, …).
- `py.typed`; a declared public surface (`from mirobody import resolve,
  resolve_reading, parse_file, Resolution, Reading`, lazily);
  `mirobody.BUNDLE_VERSION` (`loinc-2.82+<date>-<digest>`) with a CI stamp
  check; `eval/run_eval.py` ships with `--testset`.

### Fixed

- **A percentage and a count are two analytes.** `中性粒细胞` at `62 %` is
  26511-6, at `4.2 10*9/L` is 26499-4; all five white-cell lines in four
  spellings, and the inline unit is read out of the value.
- `Hemoglobin A1c` answered 41995-2 while `HbA1c` answered 4548-4.
- A trailing acronym that REPEATS the stem is stripped (`总胆固醇 TC`); one
  that NARROWS it is not (`Protein CSF` abstains).
- `resolved=True, loinc=""` is unreachable: a deprecated corpus row no longer
  wins over the LOINC-bearing row behind it (+3.4 points coverage).
- A switched variant reported the pre-switch name; `呼吸频率` did not resolve;
  `eGFR` answered a heart-failure marker; a curated 乙肝e抗原 row pointed at
  nothing; `resolve()` now honours `loinc_skip.txt`.
- **The resolver holds 70% less and loads 3× faster** (514 → 156 MB, 1.09 →
  0.28 s cold, 0.76 → 0.07 ms per call): byte blobs plus int32 offsets
  instead of a pickled object array and CSV text. Identical on all 7,354 eval
  cases.
- The semantic tier's safety gates cannot silently vanish; one copy of the
  alias tables; the runtime no longer imports the build tooling; `boto3` is
  declared.

### Removed

- 17 MB of bundle members and 19,000 lines (`indicator/fhir/embeddings/`,
  `indicator/fhir/resolve/`) that no install can read or run — pruned from
  the wheel, kept in git, guarded by `scripts/check_wheel_data.py`.

## 1.2.2

### Added

- `indicator.fhir.units.pick_display_unit` — the unit a merged series
  displays in (most frequent, ties to the latest).

### Fixed

- `parse_value_unit` glued `240 10⁹/L` into `240109/L`; the author's
  whitespace boundary is respected.
- The pulse conversion tables drifted from the UCUM engine (lb, glucose molar
  mass); they derive from it now.
- An attachment-only chat turn was refused as empty; it becomes a stand-in
  question in the request's language (#39, #41).
- `/uploads/` paths moved under the model mid-turn as the descriptive
  filename arrived; the turn's attachments keep the names they were attached
  under (#40, #42).

## 1.2.1 — released 2026-08-23

The first release in which `pip install mirobody` works: 1.0.62 shipped no
CLI, no `mirobody.engine`, and LFS pointer stubs for its data. Version jumps
1.0.62 → 1.2.1. Checkout deployments: the MCP tool rename below is the one
real break; `/chat` and `/drive` redirect to `/ask` and `/data`; schema files
never drop columns.

### Breaking

- `search_health_indicators` + `fetch_health_data` → one
  `query_health_indicators` with server-side `aggregate`, a discovery mode,
  compact pipe-table results and a `limit` ceiling.
- A user's saved prompt is APPENDED to the system prompt instead of replacing
  it. `GET /api/prompts` takes `?agent=`.

### Added

- **One key runs everything:** `OPENROUTER_API_KEY` or `DASHSCOPE_API_KEY`
  drives chat, vision and embeddings; `<PROVIDER>_BASE_URL` for self-hosted
  endpoints; `PRODUCTION: true` refuses placeholders and demo codes;
  `BOOTSTRAP_SCHEMA: false` turns off DDL replay.
- Every demo account owns a thin record beside the shared synthetic one.
- A zero-key deployment marks uploads *failed* with the reason; `/api/models`
  lists only providers whose key resolves.
- MCP 2026-07-28 (stateless revision); `resolve_indicator` and
  `normalize_unit` over MCP; Agent Skills at `/skills/`; `mirobody parse` /
  `resolve` CLI; the resolver coverage benchmark in CI.
- `GET /api/v1/health-indicators` and `POST .../reading` (correct or
  soft-delete one reading); data-gated `tools/list`.
- `POST /api/standardize`, `POST`/`GET`/`DELETE /api/data` — shaped like the
  hosted API, without `/v1`, tenancy fields or an implicit delete-all;
  `engine.parse_text`.

### Fixed

- **Resolution.** NFKC-lite folding and a CJK tokenizer (`LDL–C`,
  `fasting_glucose`); `名称(缩写)` resolves and refuses when the halves
  disagree (0% → 100% on 6,641 terms); device vocabulary (`steps`, `SpO2`,
  `静息心率`, …); the abbreviation column (`HGB` had answered HbA1c, `HCT`
  calcitonin; `CA`/`PT`/`MG` are refused). Coverage 32/94 → 211/211.
- **Security.** Deleting a document did not stop the agent reading it (the
  workspace copy and the profile summary are withdrawn inline); cross-user JWT
  leak in `resources/read`; stored SQL injection in `get_genetic_data`;
  `KeyError` on a JSON-RPC request without `id`; credentials in error logs;
  care-circle sharing broken by a one-argument `isinstance()`; raw exception
  text to callers; ages one year too high.
- A malformed tool call ended the turn as an empty answer;
  `InvalidToolCallRepairMiddleware` bounces it back to the model.
- Local-storage file URLs hard-coded `localhost:18080`; the upload gate
  rejected audio, HEIC and Markdown its handlers accepted.
- **Packaging.** Wheels carry the data bundles (LFS in CI, `package-data`);
  undeclared `numpy`/`anthropic`/`python-multipart` declared; the web client
  left the wheel; `utils/config` and `utils/db` no longer import the database
  stack at module scope, so the engine runs with numpy alone; tests no longer
  ship; DDL moved to `mirobody/schema/`; `MANIFEST.in` so the sdist installs.

### Changed

- `costStatistics` reports tokens only; the dollar table is gone.
- MCP schemas come from the official SDK (`func_metadata`) — `dict`,
  `Literal`, `Enum` and `Annotated` bounds had all been read as `"string"`.
- Stage ② is `Standardize`, stage ③ is `Answers`. The agent layer is one
  package (`mirobody/agent/`); routers are `mirobody/server/routers/`.
- `pulse/CLAUDE.md` was shipping to PyPI; it is `pulse/README.md`. Long-form
  guides moved to `docs/`; bare `pytest` runs the whole suite.

### Removed

- The `/charts` mount, the remote-config fetch (`CONFIG_SERVER`), dead config
  keys (`FILE_ANALYSIS_PROVIDER`, `VITAL_*`, `RENPHO_*`), and ~1,100 lines of
  verified-dead code.
