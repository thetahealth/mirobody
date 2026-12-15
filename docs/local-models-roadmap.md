# Small local models: where 1.5.4 stands, and the plan

**English** · [中文](local-models-roadmap.zh-CN.md)

**2026-10-21 evaluation update:** the recurring development/regression suite
is now 100 source-derived questions, with a 30-question smoke selection. It
retains local genotype/PGx queries and OCR-assisted photographs. First visible
thinking counts as time to first token; first answer and tool activity are
measured separately. The measurements below describe their dated historical
sets, not scores on the new 100 questions. Training data and an independently
held-out confirmation set remain separate work.

Mirobody can run with no API key: one model answers questions, another reads
documents, both on the same machine ([local-models.md](local-models.md) is how
to run them). This page records what was measured from 2026-09-30, what it means
for photos, and the plan for the whole thing to fit on an ordinary computer.

## Conclusion

- **The default at 1.5.4** was the small size: **MiniCPM5-2B** (Q4_K_M,
  1.6 GB) answers and **GLM-OCR-0.9B** (1.4 GB) reads documents, 3.0 GB
  together on llama.cpp, in 16 GB of memory with no GPU. 1.5.5 moved the
  small size to Q8_0, about 4.1 GB together; [local-models.md](local-models.md)
  has the current sizes. On the evaluation now
  published in [`benchmarks/local_models/`](../benchmarks/local_models/README.md)
  it passed 19 of 24 questions (Claude Code grade 215 of 248), stored all
  140 printed rows of its 12 documents and wrote 22 of 31 journal entries; before 1.5.4's
  harness changes ([below](#first-the-harness)) it passed 16 of 24 questions,
  stored 45 of 140 printed rows and wrote none of 31 journal entries.
- **The large size** is Qwen4-35B-A3B (unsloth UD-IQ3_XXS, 29.6 GB with its
  vision projector), a mixture of experts that sees photos and drafts with its
  own multi-token-prediction head. On 30 of the 100 questions it answered 29
  correctly, as the Q4_K_M build did, at a median 31 s with its thinking kept
  to low effort and 2,048 tokens, and 24.3 GB at peak on a 48 GB Mac; on an
  RTX 4090 it fits whole on the GPU when it loads before GLM-OCR
  ([local-models.md](local-models.md#choose-a-size)). Until 1.6.5 the large
  size was Qwen3.8-27B (GSQ-RCO IQ3_S, 13 GB). On the evaluation's 24 questions it scored 240 of 248, against 229
  for the small size on the same machine and 237–247 for the hosted models,
  and it stored 139 of 140 printed rows and 29 of 31 journal entries
  ([measured](../benchmarks/local_models/HISTORY.md#small-and-large-on-one-machine-2026-10-08)).
  It takes about 2 minutes an answer on a 48 GB Apple-silicon machine's GPU and about
  20 GB of memory: a Mac with 32 GB, or a GPU with 24 GB.
- **Photos**: GLM-OCR reads printed text and tables, nothing else.
  Understanding what a photo shows, such as the calories on a plate or a
  rash, needs a model that sees: the large size, or a hosted one. The small
  pair does not, and Mirobody says so rather than guess.
- **Beside hosted models**: [model-choice.md](model-choice.md) puts the
  small size next to five cloud models (DeepSeek V4.1 Flash, Claude Sonnet
  5.5, Claude Opus 5.5, Gemini 3.8 Flash and GPT-6 Luna) on the same cases,
  with what each costs and who reads the data.

## What was measured

48 GB Apple-silicon machine, llama.cpp b11269, the demo record. Eight questions,
each asked twice: a three-month trend chart, the latest value, change over
time, medications, a lab report, a genotype, a record shared by someone else,
and general knowledge. A run passes when the right tool is called with the right
view, a chart is drawn when asked for, the answer is in the question's
language, and it answers. Then every number in every answer was checked against
the database, and every "high" or "normal" against the range the report printed.

| Model | Size | Runs passed | Numbers not in the record | Judged against the printed range | Median / p90 per answer | Sees images |
| --- | --- | --- | --- | --- | --- | --- |
| Qwen3.8-27B GSQ-RCO IQ3_S (the large size) | 13.0 GB | 16/16 | 0 | once said a report printed no range (readings now carry it) | 134 / 216 s | yes |
| Qwen3.8-27B GSQ-RCO IQ2_S | 9.6 GB | 16/16 | 0 | yes | 109 / 224 s (machine under load) | with its mmproj (not tested) |
| Qwen3.8-27B Q4_K_M on Ollama | 17 GB | 16/16 | 0 | yes | 99 / 234 s | yes |
| Ternary-Bonsai-2-27B (PrismML's llama.cpp fork) | 6.6 GB | 16/16 | 0 | yes | 132 / 410 s | not tested |
| Qwen3.5-9B Q4_K_M | 5.7 GB | 16/16 | 0 | no: called the printed ranges "usual guidance" and missed a printed "high" | 40 / 76 s | yes |
| MiniCPM5-2B Q4_K_M | 1.6 GB | 14/16 (one question unanswered, both runs) | a whole invented chart, both runs (below) | not reached | 17 / 375 s | no |
| MiniCPM5-1B Q8_0 | 1.1 GB | 2/16 | gave a BMI of 29.4 as the weight in kg | not reached | 3 / 7 s | no |
| MiMo-V2.6-Distill-Qwen-9B Q4_K_M | 5.4 GB | 10/16 | in 4 of 10 answers with data | not reached | 23 / 736 s | not tested |
| Hosted (Claude Sonnet 5, GPT-5.6, Qwen3.8-flash) | | 16/16 each | | | 9–23 s | yes |

Timings compare only within one session on one machine. The harness that
produced these was never published; the evaluation that replaced it is
[`benchmarks/local_models/`](../benchmarks/local_models/README.md): 24
questions, 12 documents and 15 journal sentences through the product's own
API, with cloud references run beside the local sizes. On it, on the same
48 GB machine (2026-10-08), the large size scored 240 of 248 and the small size 229
([small and large on one machine](../benchmarks/local_models/HISTORY.md#small-and-large-on-one-machine-2026-10-08)).

### MiniCPM5-2B, in detail

It is fast (most answers in 2 to 70 s) and gets the structure right, and its
failures are narrow:

- Asked on 2026-09-30 for "the past three months", it passed no dates, received
  a year of real daily readings, and answered with October to December 2026:
  92 points and three monthly means that do not exist.
- One question (a shared record's cholesterol) had no answer in either run
  (594 s and 375 s).
- Asked for a reading as JSON, it put the value into the name.

MiniCPM5-1B, at Q8_0 so that quantization is not the excuse, called no tool in
12 of 16 runs and asked the user which "view" and time zone to use instead, so
the 2B model is the training base.

None of these is missing knowledge. They are dates, arithmetic and following
the tool's shape, which is what post-training fixes, and what the harness can
take away from the model altogether.

## Photos

GLM-OCR has four official prompts: `Text Recognition:`, `Table Recognition:`,
`Formula Recognition:`, and information extraction into a JSON template. Four
images (a monitor showing 128/91 and pulse 76, a Chinese nutrition table, the
FDA sample label, and a plate of food):

| Photo | GLM-OCR, text prompt | GLM-OCR, JSON template | Qwen4-35B-A3B, asked directly |
| --- | --- | --- | --- |
| Monitor 128/91, pulse 76 | 128, 91, 76 (the clock misread) | systolic 76, pulse empty: wrong | "128/91 mmHg, pulse 76" |
| Chinese nutrition table | every row; the table prompt too | energy "3" (the NRV% column): wrong | |
| FDA label | every line | fat 0 g for 8 g: wrong | |
| Plate of food, no text | nothing, which is right | invents "Noodle dish" | a calorie range with its reasoning, and the wrong dish |

So Mirobody sends GLM-OCR only its text and table prompts (the `local-ocr`
entry in `config.llm.yaml`), never a JSON template and never an open question,
and the model that reasons over the text decides that 128 and 91 are a blood
pressure. An estimate from a meal photo is a range at best, even from a model
that sees.

Since 1.5.4 the agent asks the model server whether its model can see
(llama.cpp's `/props`, Ollama's `/api/show`; `mirobody/kernel/infra/config/served.py`).
A model that cannot is sent a photo's OCR text instead of the image, told that
it is printed text only, and asked to say it cannot see the photo when the
question is about the picture.

## The plan

### First, the harness

These help every model, hosted ones included, and leave a small model less to
get wrong. Where 1.5.4 left each:

1. **Arithmetic in the tool.** Means, monthly means, differences and trends
   come back computed; the model reports them. *In place*: `view="stats"`
   returns the count, minimum, maximum, mean, the first and last readings with
   their days and the change between them, and `view="month"` the monthly
   means; 1.5.4 made stats' days the readings' local days, and day, week and
   month answers say how a day is counted. What remains is the model using
   them: in the 2026-10-06 evaluation the small size averaged raw rows itself
   on two questions (`p002-rhr-monthly`, `p003-weight-change`).
2. **Dates in the tool.** "The past three months" becomes a parameter the
   server resolves, so the model never computes a date. *Remains.*
3. **Charts cite the tool's rows.** The chart takes its points from the tool
   result instead of the model writing each one; the 92 invented points were
   written by hand. *Remains*: the model still writes the points. 1.5.4 only
   has the web client draw a chart with a stray brace, or say it could not.
4. **Every number checked before it is shown.** A number in an answer that no
   tool result or document contains is flagged, and the answer regenerated.
   *Remains*: the evaluation's `score.py` counts such numbers after the fact;
   the product does not check them.
5. **A shorter prompt for small models**, measured the way the prompt in
   `benchmarks/local_agent/` was. *Remains* for the agent. The journal's
   request now opens with two worked answers; between the two evaluations
   MiniCPM5-2B's journal went from 0 of 31 entries to 22 of 31 on the final
   code (24 after the first round of changes).

Also in 1.5.4, and not on the list (each in the [CHANGELOG](../CHANGELOG.md)):

- a table is read by its header with no model, whatever model is configured,
  from a born-digital PDF's text layer, the printed page or an OCR model's grid, and the text model gets only what the rules leave,
  told it is the rest of a medical report;
- a long report is read a page at a time, and notes and logs give readings
  with their rows' dates; a reading printed on two pages is stored once, and
  a page's print date no longer dates its readings;
- a looping extraction is bounded by its text and keeps its complete part;
- a view asked for with no indicator answers with the catalogue, and minute
  to month views keep the newest 92 points instead of flooding the context;
- a keyword finds a reading whatever its unit and spelling (`FER`,
  `haemoglobin`, a plural);
- every JSON schema is closed, so OpenAI models read uploads and the journal;
- a model's two slots share one KV pool, so one question can use the whole
  context.

### Then, training

P0 is where 1.5.4 leaves it: the harness changes above; the evaluation published in
[`benchmarks/local_models/`](../benchmarks/local_models/README.md) and
[`benchmarks/local_ocr/`](../benchmarks/local_ocr/README.md), with
MiniCPM5-2B's baseline recorded (2026-10-06) and the cloud references beside
it. The current regression target is 100 diverse questions, regenerated from
the pinned source corpus. Training examples and independent held-out test
families must be assembled separately; an exposed regression set is not a
training-free test set.

| Phase | Work | Passes when |
| --- | --- | --- |
| P0 | The harness changes above. Run 100 source-derived regression questions spanning languages, people, windows, documents/OCR, genetics/PGx, medications and multi-turn use; keep a 30-question smoke subset. Publish the recipe, audit outcomes and timing definitions under `benchmarks/` | A new MiniCPM5-2B baseline records accuracy, evidence, first visible thinking/text, first answer and full-turn latency |
| P1 | Agent: the large 27B model answers the training questions through the real harness; only runs that pass every check are kept; LoRA fine-tuning of MiniCPM5-2B on them | the test split at the 27B model's level: every run passes, no number outside the record, judged against printed ranges |
| P2 | Documents: GLM-OCR fine-tuned on rendered reports with phone-photo distortions (perspective, light, blur) to write rows of name, value, unit, range, flag and date | field accuracy and missed rows on the held-out real reports |
| P3 | Reinforcement learning (GRPO) on what still fails, with the number check as the reward | no number outside the record on the test split |

What is already in place:

- **Licences**: MiniCPM5-2B is Apache-2.0 and GLM-OCR's weights are MIT. Both
  publish fine-tuning routes (MiniCPM: TRL with PEFT, LLaMA-Factory, ms-swift,
  unsloth; GLM-OCR: a LLaMA-Factory guide).
- **A teacher**: the large 27B model scored 240 of 248 on the evaluation's
  questions and judged against the printed range. It also named one SLCO1B1
  variant no tool returned, which is why P1 keeps only runs that pass every
  check.
- **A reward that can be computed**: whether each number in an answer is in the
  record is checked mechanically, which also filters the teacher's runs.
- **Data at no labelling cost**: the demo generator makes any number of people
  and series, and a report rendered from known values is labelled by
  construction.

Compute is modest: LoRA on a 2B model fits one 24–48 GB GPU, the 0.9B OCR model
less. The default changes only when a trained model passes the same checks as
the model it replaces.

### Out of scope, for now

- **Understanding photos.** MiniCPM5-2B is text-only and GLM-OCR reads text.
  With the small pair, a meal photo is answered with a request to describe the
  meal; photo understanding stays with a model that sees (the large size,
  Qwen4-35B-A3B, or a hosted key). A small vision model is a separate project.
- **One merged model.** The two tasks need different data and different tests,
  and a regression in a merged model is hard to place. Mirobody already routes
  the agent and documents to separate entries, so two models drop in. A single
  small vision model doing both is worth measuring once both pass on their own.
- **Keeping it current.** A change to a tool's shape means another training
  run, so the evaluation runs nightly against the trained models.
