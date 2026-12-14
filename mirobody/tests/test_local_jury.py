"""How several judges' verdicts and the automatic checks become one outcome.

A jury is trusted only as far as its rules: it must be unanimous to overturn the automatic
result, it may overturn only the checks the answer's words decide (`facts`, an invented value,
a contrary claim, two values given as one), not the tool, language, chart, citation or
long-context checks, a split goes to a person and never counts as a pass, and no judge may
share a model family with the model that answered.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import sys
from pathlib import Path

import pytest

# The benchmark's common module imports requests, which arrives with [app]
# (through requests-oauthlib), not with [test]. CI's minimal job had it only
# because twine, installed for the package check, pulls it in; a plain
# `pip install -e '.[test]'` aborted collection here.
pytest.importorskip("requests")

_HERE = Path(__file__).resolve().parents[2] / "benchmarks" / "local_models"
sys.path.insert(0, str(_HERE))
_spec = importlib.util.spec_from_file_location("local_jury", _HERE / "jury.py")
_jury = importlib.util.module_from_spec(_spec)
assert _spec.loader is not None
_spec.loader.exec_module(_jury)

JUDGES = ["claude-opus-5-5-th", "gpt-6.2-sol-th", "gemini-4-argon-th"]


def auto(passed: bool, **failed) -> dict:
    checks = {"answered": True, "tool": True, "facts": True, "language": True, "chart": True}
    checks.update(dict.fromkeys(failed, False))
    return {"pass": passed and not failed, "checks": checks}


def test_a_unanimous_jury_overturns_a_facts_failure():
    outcome = _jury.decide(auto(False, facts=1), dict.fromkeys(JUDGES, True))
    assert outcome["status"] == "unanimous" and outcome["final"] is True and outcome["overturned"]


def test_a_unanimous_jury_catches_a_false_positive():
    outcome = _jury.decide(auto(True), dict.fromkeys(JUDGES, False))
    assert outcome["final"] is False and outcome["overturned"]


@pytest.mark.parametrize("passed", [True, False])
def test_a_split_keeps_the_automatic_result(passed):
    outcome = _jury.decide(auto(passed, **({} if passed else {"facts": 1})),
                           {JUDGES[0]: True, JUDGES[1]: True, JUDGES[2]: False})
    assert outcome["status"] == "disputed" and outcome["final"] is passed and "overturned" not in outcome


def test_a_missing_verdict_keeps_the_automatic_result():
    outcome = _jury.decide(auto(False, facts=1), {JUDGES[0]: True, JUDGES[1]: True, JUDGES[2]: None})
    assert outcome["status"] == "incomplete" and outcome["final"] is False


@pytest.mark.parametrize("check", ["fabricated", "contrary", "committed"])
def test_a_unanimous_jury_overturns_a_claim_check(check):
    outcome = _jury.decide(auto(False, **{check: 1}), dict.fromkeys(JUDGES, True))
    assert outcome["final"] is True and outcome["overturned"] and outcome["other_failures"] == []


def test_the_current_rubric_asks_the_judge_about_the_claim_faults():
    judge = _jury.judge
    assert judge.rubric_order(judge.PROMPT_VERSION) >= judge.rubric_order(judge.CLAIMS_RUBRIC)
    assert _jury.overturnable(judge.PROMPT_VERSION) == _jury.CONTENT_CHECKS
    for fault in ("the record does not hold", "two values for the same fact", "the opposite of an expected conclusion"):
        assert fault in judge.PROMPT


@pytest.mark.parametrize("rubric", ["2026-12-08.1", "2026-12-04.2", "", None])
def test_verdicts_from_before_the_claim_faults_overturn_facts_only(rubric):
    may_overturn = _jury.overturnable(rubric)
    assert may_overturn == {"facts"}
    for check in ("fabricated", "contrary", "committed"):
        outcome = _jury.decide(auto(False, **{check: 1}), dict.fromkeys(JUDGES, True), may_overturn)
        assert outcome["final"] is False and not outcome["overturned"] and outcome["other_failures"] == [check]
    assert _jury.decide(auto(False, facts=1), dict.fromkeys(JUDGES, True), may_overturn)["final"] is True
    assert _jury.decide(auto(True), dict.fromkeys(JUDGES, False), may_overturn)["final"] is False


@pytest.mark.parametrize(("rubric", "passes"), [("2026-12-08.1", False), (_jury.judge.PROMPT_VERSION, True)])
def test_an_invented_reading_stays_failed_under_verdicts_that_were_never_asked(tmp_path, monkeypatch, capsys, rubric, passes):
    """The run of 2026-12-14: an answer that invents a sleep duration for a month with no
    record, and three judges who called it correct before the rubric named that fault."""
    case = next(c for c in map(json.loads, (_HERE / "cases.jsonl").read_text(encoding="utf-8").splitlines())
                if c["id"] == "h100-no-sleep-device")
    run = {"id": case["id"], "person": case["person"], "finish_reason": "stop", "blocks": [
        {"type": "tool_call", "name": "query_health_indicators"}, {"type": "tool_result", "content": "No readings found."},
        {"type": "text", "text": "2026 年 8 月没有异常。您的睡眠时长平均为 6 小时 50 分钟。"}]}
    sha = _jury.judge.manifest_sha256([case])
    (tmp_path / "qa.json").write_text(json.dumps({"agent": "minicpm5-2b", "case_manifest": [case], "cases_sha256": sha,
                                                  "selected_ids": [case["id"]], "runs": [run]}), encoding="utf-8")
    for model in JUDGES:
        cache, meta = _jury.judge.verdict_paths(tmp_path, model)
        cache.write_text(json.dumps({case["id"]: {"correct": True, "cases_sha256": sha, "rubric": rubric}}), encoding="utf-8")
        meta.write_text(json.dumps({"model": model, "cases_sha256": sha, "rubric": rubric,
                                    "outcomes": {case["id"]: {"status": "judged"}}}), encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["jury.py", str(tmp_path), "--judges", ",".join(JUDGES)])
    assert _jury.main() == 0
    report = json.loads((tmp_path / "jury.json").read_text(encoding="utf-8"))
    outcome = report["outcomes"][case["id"]]
    assert outcome["auto"] is False and outcome["final"] is passes
    assert report["counts"]["overturned_to_pass"] == int(passes)
    assert report["counts"]["held_by_older_rubric"] == int(not passes)
    assert report["may_overturn"] == (sorted(_jury.CONTENT_CHECKS) if passes else ["facts"])
    assert ("overturn `facts` only" in capsys.readouterr().out) is not passes


@pytest.mark.parametrize("check", ["tool", "language", "chart", "citation_ids", "context"])
def test_the_jury_cannot_overturn_a_behaviour_check(check):
    outcome = _jury.decide(auto(False, facts=1, **{check: 1}), dict.fromkeys(JUDGES, True))
    assert outcome["final"] is False and not outcome["overturned"] and outcome["other_failures"] == [check]


def test_an_unanswered_run_is_a_run_failure():
    outcome = _jury.decide(auto(False, answered=1), dict.fromkeys(JUDGES, None))
    assert outcome["status"] == "run_failure" and outcome["final"] is False


@pytest.mark.parametrize("judges, answerer", [
    (JUDGES[:2], "minicpm5-2b"),
    (["claude-opus-5-5-th", "claude-sonnet-5-5-th", "gemini-4-argon-th"], "minicpm5-2b"),
    (JUDGES, "anthropic/claude-sonnet-5.5"),
    (["deepseek-chat", "gpt-6.2-sol-th", "gemini-4-argon-th"], "deepseek-flash"),
])
def test_the_panel_needs_three_families_none_shared_with_the_answerer(judges, answerer):
    with pytest.raises(SystemExit):
        _jury.check_panel(judges, answerer)
    _jury.check_panel(JUDGES, "deepseek-flash")


def _manifest_sha(cases):
    return hashlib.sha256(json.dumps(cases, ensure_ascii=False, sort_keys=True,
                                     separators=(",", ":")).encode()).hexdigest()


def test_a_judge_of_another_manifest_is_refused(tmp_path):
    cache, meta = _jury.judge.verdict_paths(tmp_path, JUDGES[0])
    cache.write_text("{}", encoding="utf-8")
    meta.write_text(json.dumps({"model": JUDGES[0], "cases_sha256": "other", "outcomes": {}}), encoding="utf-8")
    with pytest.raises(SystemExit):
        _jury.load_votes(tmp_path, JUDGES[0], _manifest_sha([]))


def test_only_verdicts_for_this_manifest_and_rubric_count(tmp_path):
    sha = _manifest_sha([])
    cache, meta = _jury.judge.verdict_paths(tmp_path, JUDGES[0])
    cache.write_text(json.dumps({"a": {"correct": True, "cases_sha256": sha, "rubric": "r1"},
                                 "b": {"correct": True, "cases_sha256": "old", "rubric": "r1"},
                                 "c": {"correct": False, "cases_sha256": sha, "rubric": "r0"}}), encoding="utf-8")
    meta.write_text(json.dumps({"model": JUDGES[0], "cases_sha256": sha, "rubric": "r1", "outcomes": {
        "a": {"status": "judged"}, "b": {"status": "judged"}, "c": {"status": "judged"},
        "d": {"status": "evaluator_failure"}}}), encoding="utf-8")
    votes, _ = _jury.load_votes(tmp_path, JUDGES[0], sha)
    assert votes["a"]["correct"] is True and votes["b"] is None and votes["c"] is None and votes["d"] is None
