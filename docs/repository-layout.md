# Repository layout

**English** · **[中文](repository-layout.zh-CN.md)**

Where each of the three stages — ① Collect, ② Standardize, ③ Agent — lives,
and the two forms the code ships in. Moved here from the README in 1.4.1; the
README keeps the one-line map.


```
mirobody/
├── kernel/        the code the stages share, where numpy is enough:   ┐ the library:
│                  the vocabulary: resolver · units/ · lexical ·       │ numpy only,
│                  zh_fold · value_scale · bundle;                     │ 2 packages
│                  what a reading MEANS, as pure functions: metrics ·  │
│                  series · local_day · quality · overlay · meds ·     │
│                  query · tools · ops · connect · sink · events ·     │
│                  evidence · memory · decoders/;                      │
│                  the plumbing: req_ctx · tasks · plugin_dirs ·       │
│                  i18n · file_types · coerce · llm_output             │
├── res/           the shipped LOINC bundles, catalog/metrics.tsv      ┘
├── kernel/infra/  the shared code that needs more than numpy: config/ · db · llm/ ·
│                  http · sse · net · prompts · render · log. It imports no stage and
│                  only the stages import it, so a base install never loads it
├── collect/       ① Collect     providers, file parsing, store, read (Postgres)
├── standardize/   ② Standardize the pure seam (fold · parse · series · code · names ·
│                  observation · devices), the catalogue, aggregate/ and derive/
├── agent/         ③ Agent       models/ filesystem/ wire/ middleware/ tools/ chat/
├── documents/     a file becomes text, by kind (PDF text layer, OCR for scanned pages
│                  only, Office, text), and text becomes readings: parse_file()  [parse]
├── mcp/           the MCP server
├── server/        the HTTP application: routers, auth, middleware, the built web client
├── user/          identity and the care circle: who may read whose record
└── schema/        the DDL, replayed at boot in dev

benchmarks/        public benchmark suites + the resolver scoring harness
demo/              the care-circle demo fixture                    a checkout
examples/          runnable library/parse/MCP/agent samples        has them, a
frontend/          the bundled web client                          pip install
scripts/           build, packaging and release-gate scripts       does not
```

**Two forms, and they want opposite things.** The PyPI package is a LIBRARY and
is meant to be small enough that nobody has to think about it: `pip install
mirobody` is **2 packages, 67 MB**: `kernel/` and `res/`, on numpy.
`[parse]` adds document reading, `[agent]` the harness as a library; `[app]` is everything, and the only thing that
installs it is `requirements.txt`, because the Docker application is
`git clone && ./deploy.sh` and never a pip install.

**Machine-enforced, not documented:** six import-linter contracts hold the
lines — the library layer imports nothing but numpy, the engine never imports
the agent layer, and `collect` and `standardize` each have one front door — and
`lint-imports` fails the build. A separate gate, `scripts/check_wheel_data.py`, keeps the bundle-build passes and the
v2 semantic pipeline — 19,000 lines nobody who installs the package can run —
out of the artifact.

→ [Architecture](https://docs.mirobody.ai/en/concepts/architecture/) ·
[CONTRIBUTING.md](../CONTRIBUTING.md)

---

