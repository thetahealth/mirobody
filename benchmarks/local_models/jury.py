"""Combine three or more judges' verdicts with the automatic checks.

`judge.py` asks one model; run it once per judge, then this decides each answer:

* every judge agrees -> that verdict stands, even against the automatic checks, so a
  unanimous jury overturns a scorer false negative or catches a false positive;
* the judges split -> "disputed": the automatic result stands and the case is listed
  with each objection. Checked against an earlier case-by-case review, most splits were
  one judge holding an answer's side remarks to a stricter standard than the other two;
  sending each to a person would mean reading a large share of every run by hand, while
  keeping the automatic result never left a run less accurate than having no jury;
* a judge has no verdict (evaluator failure, not judged) -> "incomplete": the automatic
  result stands and the case is listed.

A jury reads the answer's content, so it can only overturn the content checks: `facts` and the
three claim checks (`score.CLAIM_CHECKS`: an invented value, a contrary claim, two values given
as one), which read the same words with rules a judge may see past. An answer
that also failed on the tool it used, its language, a requested chart, a made-up citation
or an unexercised long context stays failed: those are product behaviour, not wording.
Verdicts bought under a rubric older than `judge.CLAIMS_RUBRIC` were never asked about the
three claim faults, so they overturn `facts` only; an answer they called correct stays failed
on a claim check until `judge.py` is run again.

The judges must come from at least three different model families and none from the family
of the model that answered: a model grading its own family is not a second reader. All of
them must have judged the same case manifest under the same rubric, and the automatic
result is recomputed here from that manifest, so both readers use one gold.

    for m in claude-sonnet-5-5 gpt-6.2-sol gemini-4-argon; do
        python benchmarks/local_models/judge.py results/full --model "$m"; done
    python benchmarks/local_models/jury.py results/full --judges claude-sonnet-5-5,gpt-6.2-sol,gemini-4-argon
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import judge
from score import CLAIM_CHECKS, score_case

MIN_JUDGES = 3
#: What the answer's words decide, and so what a unanimous jury may overturn.
CONTENT_CHECKS = frozenset({"facts", *CLAIM_CHECKS})

#: Model id patterns by maker; an id matching none is its own family.
FAMILIES = (("anthropic", r"claude|anthropic"), ("openai", r"\bgpt|openai|\bo\d"), ("google", r"gemini|gemma"),
            ("deepseek", r"deepseek"), ("qwen", r"qwen"), ("minicpm", r"minicpm"), ("zhipu", r"\bglm"),
            ("meta", r"llama"), ("mistral", r"mistral"), ("moonshot", r"kimi|moonshot"),
            ("bytedance", r"doubao"))


def family(model: str) -> str:
    low = model.casefold()
    return next((name for name, pattern in FAMILIES if re.search(pattern, low)), low)


def check_panel(judges: list[str], answerer: str) -> None:
    if len(judges) < MIN_JUDGES:
        raise SystemExit(f"a jury needs at least {MIN_JUDGES} judges, got {len(judges)}")
    families = [family(j) for j in judges]
    if len(set(families)) != len(families):
        raise SystemExit(f"judges must come from different model families: {dict(zip(judges, families, strict=True))}")
    if family(answerer) in families:
        raise SystemExit(f"{answerer} answered; a {family(answerer)} judge cannot sit on its jury")


def overturnable(rubric: str | None) -> frozenset[str]:
    """The checks a jury of this rubric may overturn: `facts` always, the claim checks only
    when the rubric named their faults to the judge."""
    knows_claims = judge.rubric_order(rubric) >= judge.rubric_order(judge.CLAIMS_RUBRIC)
    return CONTENT_CHECKS if knows_claims else frozenset({"facts"})


def decide(auto: dict, votes: dict[str, bool | None], may_overturn: frozenset[str] = CONTENT_CHECKS) -> dict:
    """One answer's outcome from its automatic score and each judge's vote."""
    other_failures = sorted(k for k, ok in auto["checks"].items() if not ok and k not in may_overturn)
    if not auto["checks"].get("answered", False):
        return {"status": "run_failure", "final": False, "other_failures": other_failures}
    if any(v is None for v in votes.values()):
        return {"status": "incomplete", "final": auto["pass"], "other_failures": other_failures}
    if len(set(votes.values())) > 1:
        return {"status": "disputed", "final": auto["pass"], "other_failures": other_failures}
    (unanimous,) = set(votes.values())
    final = unanimous and not other_failures
    return {"status": "unanimous", "final": final, "other_failures": other_failures,
            "overturned": final != auto["pass"]}


def load_votes(results: Path, model: str, manifest_sha: str) -> tuple[dict, dict]:
    """This judge's verdict per case, None where it has none for this manifest."""
    cache_path, meta_path = judge.verdict_paths(results, model)
    if not cache_path.exists() or not meta_path.exists():
        raise SystemExit(f"{model} has not judged {results}; run judge.py --model {model} first")
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    if meta.get("cases_sha256") != manifest_sha or meta.get("model") != model:
        raise SystemExit(f"{model} judged another case manifest; rerun judge.py with the same --cases-file")
    cache = json.loads(cache_path.read_text(encoding="utf-8"))
    votes = {}
    for case_id, outcome in meta.get("outcomes", {}).items():
        entry = cache.get(case_id) or {}
        judged = (outcome.get("status") == "judged" and entry.get("cases_sha256") == manifest_sha
                  and entry.get("rubric") == meta.get("rubric"))
        votes[case_id] = entry if judged else None
    return votes, meta


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("results", type=Path, help="a results directory holding qa.json and the judges' files")
    ap.add_argument("--judges", required=True, help="comma-separated judge model ids, as given to judge.py --model")
    ap.add_argument("--cases-file", type=Path, default=None, help="the manifest the judges were given, if not the frozen one")
    args = ap.parse_args()

    run_data = json.loads((args.results / "qa.json").read_text(encoding="utf-8"))
    judges = [j.strip() for j in args.judges.split(",") if j.strip()]
    answerer = run_data.get("agent")
    if not answerer:
        raise SystemExit("qa.json names no answering model ('agent'); the panel cannot be checked")
    check_panel(judges, answerer)
    manifest, source = judge.load_manifest(run_data, args.cases_file)
    manifest_sha = judge.manifest_sha256(manifest)
    cases = {c["id"]: c for c in manifest}
    panel = {model: load_votes(args.results, model, manifest_sha) for model in judges}
    rubrics = {meta.get("rubric") for _, meta in panel.values()}
    if len(rubrics) != 1:
        raise SystemExit(f"the judges used different rubrics: {sorted(map(str, rubrics))}")
    (rubric,) = rubrics
    may_overturn = overturnable(rubric)

    runs = {r["id"]: r for r in run_data.get("runs") or []}
    selected = run_data.get("selected_ids") or list(runs)
    outcomes = {}
    for case_id in selected:
        run, case = runs.get(case_id), cases.get(case_id)
        if run is None or case is None:
            outcomes[case_id] = {"status": "missing_run" if run is None else "unknown_case", "final": False}
            continue
        auto = score_case(case, run)
        entries = {model: votes.get(case_id) for model, (votes, _) in panel.items()}
        outcome = decide(auto, {model: None if e is None else e["correct"] for model, e in entries.items()},
                         may_overturn)
        outcome.update({"auto": auto["pass"],
                        "votes": {m: None if e is None else e["correct"] for m, e in entries.items()},
                        "notes": {m: e.get("note") for m, e in entries.items() if e and not e["correct"]}})
        outcomes[case_id] = outcome

    counts = {"selected": len(selected),
              "auto_pass": sum(bool(o.get("auto")) for o in outcomes.values()),
              "jury_pass": sum(o["final"] is True for o in outcomes.values()),
              "overturned_to_pass": sum(bool(o.get("overturned")) and o["final"] is True for o in outcomes.values()),
              "overturned_to_fail": sum(bool(o.get("overturned")) and o["final"] is False for o in outcomes.values()),
              **{status: sum(o["status"] == status for o in outcomes.values())
                 for status in ("unanimous", "disputed", "incomplete", "run_failure", "missing_run", "unknown_case")}}
    # Answers every judge called correct that stay failed on a check their rubric never named.
    held = sorted(case_id for case_id, o in outcomes.items() if o["status"] == "unanimous" and all(o["votes"].values())
                  and set(o["other_failures"]) & (CONTENT_CHECKS - may_overturn))
    counts["held_by_older_rubric"] = len(held)
    report = {"answerer": answerer, "judges": judges, "rubric": rubric, "may_overturn": sorted(may_overturn),
              "cases_sha256": manifest_sha, "cases_source": source, "counts": counts, "outcomes": outcomes}
    (args.results / "jury.json").write_text(json.dumps(report, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(json.dumps(counts, ensure_ascii=False))
    print(f"automatic {counts['auto_pass']}/{counts['selected']}, jury {counts['jury_pass']}/{counts['selected']} "
          f"({counts['disputed']} disputed and {counts['incomplete']} incomplete, both kept automatic)")
    if may_overturn != CONTENT_CHECKS:
        print(f"rubric {rubric} is older than {judge.CLAIMS_RUBRIC}, the first to name the claim faults: these verdicts "
              f"overturn `facts` only. {len(held)} answer(s) they called correct stay failed on "
              f"{'/'.join(sorted(CONTENT_CHECKS - may_overturn))}; run judge.py again to have those judged.")
    for case_id, o in outcomes.items():
        if o.get("overturned") or o["status"] in ("disputed", "incomplete"):
            label = "overturned" if o.get("overturned") else o["status"]
            print(f"  {case_id}: {label} auto={o['auto']} votes={o['votes']}"
                  + (f" kept failing on {o['other_failures']}" if o["other_failures"] else ""))
            for model, note in o["notes"].items():
                print(f"      {model}: {note}")
    return int(counts["incomplete"] > 0 or counts["missing_run"] > 0 or counts["unknown_case"] > 0)


if __name__ == "__main__":
    raise SystemExit(main())
