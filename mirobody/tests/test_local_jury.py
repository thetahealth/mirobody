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
