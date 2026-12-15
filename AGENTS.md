# Working on Mirobody with a coding agent

Read this before touching the tree. It is the short version of
[CONTRIBUTING.md](CONTRIBUTING.md) plus the things an agent gets wrong first.

## What this is

A Python 3.12+ health-data engine: three stages, one folder each, on one
library they share. The layering is machine-checked (`lint-imports`,
contracts in `pyproject.toml`):

| Layer | Where | Installs with | May import |
|---|---|---|---|
| The kernel (the library) | **`kernel/`**, every helper more than one stage uses that needs only numpy: the vocabulary (`resolver`, `units/`, `lexical`, `zh_fold`, `value_scale`, `bundle`, `_strtab`), the rules a reading obeys (`metrics`, `series`, `local_day`, `quality`, `overlay`, `meds`, `query`, `tools`, `ops`, `connect`, `sink`, `events`, `evidence`, `memory`, `decoders/`) and the plumbing (`req_ctx`, `tasks`, `plugin_dirs`, `i18n`, `file_types`, `coerce`, `llm_output`); toolbox: `testing/` | `pip install mirobody` (numpy only) | each other, nothing else |
| The kernel's infrastructure | **`kernel/infra/`**, the shared code that needs a database, a model client or the network: `config/`, `db`, `llm/`, `http`, `sse`, `net`, `prompts`, `render`, `log`, `crypto`, `ephemeral`, `scheduler`, `distributed_lock` | `[parse]` / `[agent]` / `[app]` | the kernel and third-party packages, no stage; only the stages import it |
| ① Collect + storage + MCP | **`collect/`**, `documents/` (a file to text, and `parse_file`: text to readings), `user/`, `task/`, `mcp/` | `[parse]` / `[app]` | no `langchain*`, `langgraph`, `deepagents` |
| ② Standardize | **`standardize/`**: the pure seam (`fold`, `parse`, `series`, `outcome`, `code`, `names`, `unit_spec`, `observation`, `icpc3`, `devices`, `terminology`, `indicators_info`, `canonical_units`) and the parts that reach a database (`aggregate/`, `derive/`, `value_range_validator.py`) | the seam with the base install; the database parts `[app]` | no agent framework, not ③ |
| ③ Agent | `mirobody/agent/` (one agent: `MirobodyAgent`, on `deepagents`), `server/` | `[agent]` (the harness as a library) / `[app]` | anything |

There is one agent, and it is not switched at request time. `BaseAgent`,
the `agent/base` package and the ChatGPT Apps widgets under `agent/resources`
were removed; do not reintroduce a second harness or a per-agent config
suffix. A deployment that wants its own harness REPLACES `MirobodyAgent` by
pointing `AGENT_DIRS` at its own directory (`agent/registry.py`). External
clients get the engine through `mirobody/mcp/` (nine tools: `resolve_indicator`,
`convert_unit`, `normalize_unit`, `query_health_indicators`, `query_medications`,
`query_genetic_data`, `query_pharmacogenomics`, `search_medical_knowledge`,
`read_medical_source`); `examples/04_mcp_tool_surface.py` prints the list.
The agent's config keys are `MODELS`, `PROMPTS`, `ALLOWED_TOOLS`,
`DISALLOWED_TOOLS`, `DEFAULT_MODEL`, `AGENT_NAME` — no suffix, and no "provider"
(in this project a provider is a device; `PROVIDERS` was the 1.4.0 spelling).

## Setup that actually works from a source clone

```bash
git lfs install && git lfs pull         # data bundles; without this `resolve` gets pointer stubs
python -m venv .venv && . .venv/bin/activate
pip install -e '.[app,test]' -c docker/constraints.txt
```

The extras are `[parse]`, `[agent]`, `[app]` and `[test]`.
`[agents]`, plural, was removed in 1.3.0 and is not the same thing as `[agent]`,
which 1.4.0 added: pip only WARNS about an unknown extra, so `-e '.[agents,test]'`
quietly installed `[test]` alone, which is how both CI workflows spent a release
running the minimal suite while reporting the full one. If a doc says `[agents]`,
`[server]` or `[cn]`, the doc is wrong.

## The gates — run all of them before you say "done"

```bash
# The five to run as you work:
ruff check mirobody examples benchmarks/windows demo   # rule set in pyproject.toml; 0 findings on main
python -m compileall -q mirobody
pytest -q               # what each install should report is in docs/testing.md;
                        # the database cases skip until MIROBODY_TEST_POSTGRES_DSN
                        # is set. The regression suite is gitignored
lint-imports            # 7 contracts, must say "0 broken"
python3 -c "import mirobody.kernel.meds, mirobody.kernel.query"   # the library layer, bare interpreter

# CI runs these as well (.github/workflows/test-build.yml), and a red one
# blocks a merge like any other. pytest does not collect the two benchmark
# directories, so a green `pytest` says nothing about them.
python demo/test_export.py
python -m unittest discover -s benchmarks/genomics -p 'test_*.py'
python -m unittest discover -s benchmarks/health_records -p 'test_*.py'
python scripts/check_comment_style.py mirobody
python scripts/check_versions.py
python -m mirobody.testing.phi_lint --root . --baseline mirobody/testing/phi_baseline.txt
```

With a live database, one more — it catches the two things a unit test cannot,
a statement that will not parse and a column that is not there:

```bash
docker compose exec -T mirobody python - --user 1 < scripts/e2e_health_data.py
```

`lint-imports` and `pytest` must run against the repo source, not an installed
wheel in the same venv — otherwise they pass vacuously.

## Rules that are not the defaults you would assume

- **No compatibility shims, no `_v2` suffixes, no "kept for backward
  compatibility".** Rename or delete; `git` remembers. When you consolidate two
  implementations, confirm they are behaviour-identical or name the difference
  in the commit and the CHANGELOG.
- **Comments say why, with evidence; never what.** A stale comment is a bug
  and part of your change. English only, quoting non-English data is fine.
- **Verify, don't reason.** Before deleting "unused" code compute reachability
  transitively (a sibling may call it). Before repeating a claim from a README,
  run the command.
- **Every observation write goes through `collect/observations.py`.** Every
  FastAPI router answers with `server/envelope.py`. Every read of a person's
  readings goes through `query.HealthQuery`. Don't add a sixth INSERT, a fourth
  envelope, or a second copy of the query — when there were two, the chat
  answer and the dashboard could disagree about the same Tuesday.
- **Code a second stage needs goes under `mirobody/kernel/`, and nowhere
  else.** A stage's folder holds that stage's own work; a helper ① and ③
  both call is kernel code, not a stage's. If it needs more than numpy (a
  database, a model client, the network), it goes under `kernel/infra/`, and
  its docstring says why. The library contracts name the package, so they
  check a new kernel module with no edit; a library module anywhere else is
  checked by nothing.
  Outside `infra/` it may import stdlib, numpy and its siblings, nothing else
  (not even `mirobody.standardize` or `kernel.infra`); `infra/` may add
  third-party packages, never a stage. Neither may contain a `test_*.py` (a
  test inside the package drags pytest into the library layer).
- **Logs carry ids, counts, durations, status codes and type names. Never a
  value.** The local PHI baseline fails on anything new; it may only shrink. An indicator NAME is not a value but it is still the answer
  to "what was measured", so it does not go in either. In a broad `except`,
  `exc_info=not is_driver_exception(e)` — a driver's message quotes the SQL
  with its bound parameters.
- **A prompt may only name tools the harness provides** (`test_prompts.py`, in
  the maintainers' suite; from a clone, grep the templates for the old name).
  Renaming a tool means the template and that registry change in the same
  commit.
- **A decode table says how to convert INTO the catalogue's unit; it never
  writes the unit down.** The unit is `metrics.METRICS[name].unit_ucum`, so a
  decoder cannot disagree with the aggregator.
- **Nothing derived is stored.** A dose's `due`/`missed`/`upcoming` come from
  the clock (`meds.slot_state`); adherence is counted, never persisted. A
  stored `missed` is a lie the moment the person marks the dose taken.
- **Logging:** `logger = logging.getLogger(__name__)` at module top; never
  `logging.info(...)` on the root logger; no emoji in log lines.
- **Provider contract:** `format_data(self, fmt_input: FormatDataInput) ->
  StandardPulseData` and `_validate_credentials(self, credentials: dict)`.
  Guide: `docs/provider-guide.md`.
- **Docs are code.** Rename a module → grep the `.md` files. The README ships
  in English, Chinese, Japanese and Russian; English first, then the other
  three, and say so if you only changed English. A gate checks the live
  editions as a set.

## Never commit

- `.env` and anything holding a key (the repo's `.gitignore` covers `.env`,
  `.venv*/`, `internal/`).
- Real health documents used for local testing. Synthetic fixtures live under
  the repo-root `demo/`; anything with a person's data stays outside the tree.

## Where things are decided

- CHANGELOG.md → "Unreleased" gets an entry for every user-visible change,
  written as *what was wrong, what changed, how to tell*.
- `docs/roadmap.md` → known defects and open design questions; close an item
  there when you fix it.
- `internal/` is gitignored planning material; nothing there is a promise.
- `docs/pipeline.md` → the eleven stages and the ten invariants, each with the
  failure it prevents. Read it before changing anything between a payload and a
  stored row.
- `docs/answers.md` → the tool surface, the applicability matrix, the envelope
  and what stops a model looping.
- `docs/medications.md` → the medication model, its state tables and its
  grammar. Marked `provisional` until a second production consumer exists.
