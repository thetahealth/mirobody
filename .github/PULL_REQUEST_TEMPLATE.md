## What this changes

<!-- One or two sentences. If it fixes an issue, "Fixes #NN". -->

## Which gate you ran

<!-- Name the command and paste the counts. The suite has two roots and the
     numbers differ; say which you ran. -->

- [ ] `pytest -q` (full local suite, both roots)
- [ ] `pytest -q mirobody` (what a clone runs)
- [ ] `lint-imports` — required for anything touching `mirobody/kernel/`, `mirobody/standardize/` or `agent/`
- [ ] `uvx ruff check mirobody examples`
- [ ] `python -m benchmarks.run_eval --testset <cases.jsonl>` — required for any resolver or bundle change. Supply a JSONL test set because the maintained set is local-only.

## Which benchmark it moves

<!-- For a resolver change, report the case count and the before/after
     coverage and wrong-rate measured on the same test set.
     "None" is a fine answer for everything else. -->
