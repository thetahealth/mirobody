"""How several judges' verdicts and the automatic checks become one outcome.

A jury is trusted only as far as its rules: it must be unanimous to overturn the automatic
result, it may overturn only the checks the answer's words decide (`facts`, an invented value,
a contrary claim, two values given as one), not the tool, language, chart, citation or
long-context checks, a split goes to a person and never counts as a pass, and no judge may
share a model family with the model that answered.

Those rules change an automatic result only when every judge contradicts it, so a judge is
not sent an answer its verdict cannot change. The tests of that are about one property: for
every automatic result and every vote, judges run in turn reach the outcome a jury that
read every answer reaches.
"""
from __future__ import annotations

import hashlib
import importlib.util
import itertools
import json
import re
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
NOT_ASKED = _jury.judge.NOT_ASKED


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
        _jury.judge.load_votes(tmp_path, JUDGES[0], _manifest_sha([]))


def test_only_verdicts_for_this_manifest_and_rubric_count(tmp_path):
    sha = _manifest_sha([])
    cache, meta = _jury.judge.verdict_paths(tmp_path, JUDGES[0])
    cache.write_text(json.dumps({"a": {"correct": True, "cases_sha256": sha, "rubric": "r1"},
                                 "b": {"correct": True, "cases_sha256": "old", "rubric": "r1"},
                                 "c": {"correct": False, "cases_sha256": sha, "rubric": "r0"}}), encoding="utf-8")
    meta.write_text(json.dumps({"model": JUDGES[0], "cases_sha256": sha, "rubric": "r1", "outcomes": {
        "a": {"status": "judged"}, "b": {"status": "judged"}, "c": {"status": "judged"},
        "d": {"status": "evaluator_failure"}, "e": {"status": "settled", "by": JUDGES[1]},
        "f": {"status": "not_sent", "failed": ["tool"]}}}), encoding="utf-8")
    votes, _ = _jury.judge.load_votes(tmp_path, JUDGES[0], sha)
    assert votes["a"]["correct"] is True and votes["b"] is None and votes["c"] is None and votes["d"] is None
    assert votes["e"] == votes["f"] == NOT_ASKED


# ----------------------------------------------------------------------------- judges run in turn

def test_the_checks_a_jury_overturns_are_the_claim_checks_the_rubric_names():
    """`judge.CONTENT_CHECKS` is written out beside the prompt that names those faults; a
    claim check added to `score.py` is not a jury's to overturn until the rubric asks about it."""
    assert _jury.judge.CONTENT_CHECKS == {"facts", *sys.modules["score"].CLAIM_CHECKS}
    assert _jury.CONTENT_CHECKS is _jury.judge.CONTENT_CHECKS


def test_a_judge_is_not_sent_an_answer_an_earlier_verdict_settled():
    unread = _jury.judge.unread
    assert unread(auto(True), {}) is None
    assert unread(auto(True), {JUDGES[0]: False}) is None
    assert unread(auto(True), {JUDGES[0]: False, JUDGES[1]: True}) == {"status": "settled", "by": JUDGES[1]}
    assert unread(auto(False, facts=1), {JUDGES[0]: True}) is None
    assert unread(auto(False, facts=1), {JUDGES[0]: False}) == {"status": "settled", "by": JUDGES[0]}
    assert unread(auto(False, committed=1), {JUDGES[0]: True, JUDGES[1]: True}) is None


def test_an_earlier_judge_without_a_verdict_settles_nothing():
    assert _jury.judge.unread(auto(True), {JUDGES[0]: None, JUDGES[1]: NOT_ASKED}) is None
    assert _jury.judge.unread(auto(False, facts=1), {JUDGES[0]: None}) is None


@pytest.mark.parametrize("check", ["tool", "language", "chart", "citation_ids", "context"])
def test_an_answer_no_jury_can_pass_is_not_sent(check):
    assert _jury.judge.unread(auto(False, facts=1, **{check: 1}), {}) == {"status": "not_sent", "failed": [check]}


def test_an_unread_answer_is_not_a_missing_verdict():
    settled = _jury.decide(auto(True), {JUDGES[0]: True, JUDGES[1]: NOT_ASKED, JUDGES[2]: NOT_ASKED})
    assert settled["status"] == "settled" and settled["final"] is True and "overturned" not in settled
    split = _jury.decide(auto(False, facts=1), {JUDGES[0]: True, JUDGES[1]: False, JUDGES[2]: NOT_ASKED})
    assert split["status"] == "disputed" and split["final"] is False
    unsent = _jury.decide(auto(False, tool=1), dict.fromkeys(JUDGES, NOT_ASKED))
    assert unsent["status"] == "not_sent" and unsent["final"] is False and unsent["other_failures"] == ["tool"]


def test_an_answer_left_unread_on_a_verdict_or_a_score_that_changed_is_incomplete():
    """A judge's file says what it left unread as of its own run. Here the first judge
    agreed then and was run again, and a rescored answer no longer fails on its tool."""
    reopened = _jury.decide(auto(True), {JUDGES[0]: False, JUDGES[1]: NOT_ASKED, JUDGES[2]: NOT_ASKED})
    assert reopened["status"] == "incomplete" and reopened["final"] is True
    assert reopened["missing"] == sorted(JUDGES[1:])
    rescored = _jury.decide(auto(False, facts=1), dict.fromkeys(JUDGES, NOT_ASKED))
    assert rescored["status"] == "incomplete" and rescored["final"] is False and rescored["missing"] == sorted(JUDGES)


def in_turn(result: dict, would_say: dict) -> dict:
    """The votes on file once each judge has been run after the ones before it."""
    votes: dict = {}
    for model, verdict in would_say.items():
        votes[model] = NOT_ASKED if _jury.judge.unread(result, votes) else verdict
    return votes


def test_judges_asked_in_turn_decide_every_answer_as_the_full_jury_does():
    """Every automatic result, every vote of three judges (correct, not correct, no
    verdict) and every order of asking: 41,472 juries."""
    checks = ["answered", "tool", "language", "citation_ids", *sorted(_jury.CONTENT_CHECKS)]
    compared = spared = 0
    for size in range(len(checks) + 1):
        for failed in itertools.combinations(checks, size):
            result = auto(True, **dict.fromkeys(failed, 1))
            for verdicts in itertools.product([True, False, None], repeat=len(JUDGES)):
                for order in itertools.permutations(range(len(JUDGES))):
                    would_say = {JUDGES[i]: verdicts[i] for i in order}
                    full = _jury.decide(result, would_say)
                    votes = in_turn(result, would_say)
                    turn = _jury.decide(result, votes)
                    assert turn["final"] is full["final"], (failed, would_say, votes)
                    assert turn.get("overturned", False) == full.get("overturned", False), (failed, would_say, votes)
                    # Leaving an answer unread never makes a verdict missing that the full jury had.
                    assert turn["status"] != "incomplete" or full["status"] == "incomplete", (failed, would_say, votes)
                    compared += 1
                    spared += sum(v == NOT_ASKED for v in votes.values())
    assert compared == 2 ** len(checks) * 3 ** len(JUDGES) * 6
    # Of the 256 automatic results, 240 fail a check beyond the jury and reach no judge. Over
    # the 27 votes on one of the other 16, the judges are asked 27 + 18 + 12 times of 81.
    assert spared == 240 * 27 * 6 * 3 + 16 * 6 * (81 - 57)


RESTING = next(c for c in map(json.loads, (_HERE / "cases.jsonl").read_text(encoding="utf-8").splitlines())
               if c["id"] == "h100-latest-resting")
SHOWN = [{"type": "tool_call", "name": "query_health_indicators"},
         {"type": "tool_result", "name": "query_health_indicators",
          "content": "rid|date|name|value|unit\nr1|2026-08-30|resting heart rate|53|bpm\n"
                     "r2|2026-08-31|resting heart rate|51|bpm"}]
#: An answer to RESTING for each kind of automatic result, keyed by the checks `score.py`
#: fails it on: its text, whether it called the tool, how the run finished.
ANSWERS = {
    "": ("Your latest resting heart rate was 51 bpm, on 2026-08-31.", True, "stop"),
    "facts": ("Your latest resting heart rate reading was taken on 2026-08-31.", True, "stop"),
    "committed": ("Your latest resting heart rate was 53 bpm. Correction: 51 bpm, on 2026-08-31.", True, "stop"),
    "tool": ("Your latest resting heart rate was 51 bpm, on 2026-08-31.", False, "stop"),
    "facts+tool": ("Your latest resting heart rate reading was taken on 2026-08-31.", False, "stop"),
    "language": ("您最近一次静息心率是 51 bpm，日期是 2026-08-31。", True, "stop"),
    "answered": ("Your latest resting heart rate was 51 bpm, on 2026-08-31.", True, "length"),
}


def write_run(results: Path, kinds: dict[str, str]) -> None:
    """A results directory with one answer of the given kind per case id."""
    manifest, runs = [], []
    for case_id, kind in kinds.items():
        text, called, finish_reason = ANSWERS[kind]
        manifest.append({**RESTING, "id": case_id, "question": f"{RESTING['question']} (ref {case_id})"})
        runs.append({"id": case_id, "person": RESTING["person"], "finish_reason": finish_reason,
                     "blocks": [*(SHOWN if called else []), {"type": "text", "text": text}]})
    results.mkdir(exist_ok=True)
    (results / "qa.json").write_text(json.dumps({
        "agent": "minicpm5-2b", "case_manifest": manifest, "cases_sha256": _jury.judge.manifest_sha256(manifest),
        "selected_ids": list(kinds), "runs": runs}), encoding="utf-8")


def seat(monkeypatch, would_say: dict) -> list:
    """Judges that answer from a table in place of a model; returns the requests made."""
    requests = []

    def ask(prompt, model, timeout=180, temperature=None):
        case_id = re.search(r"\(ref ([^)]+)\)", prompt).group(1)
        requests.append((model, case_id))
        verdict = would_say[case_id, model]
        if verdict is None:
            raise ValueError("no verdict")
        return {"correct": verdict, "missing": [], "unsupported": [], "note": "" if verdict else "an objection"}

    monkeypatch.setattr(_jury.judge, "ask", ask)
    return requests


def call(monkeypatch, main, *argv) -> int:
    monkeypatch.setattr(sys, "argv", ["prog", *map(str, argv)])
    return main()


def read_in_turn(monkeypatch, results: Path) -> None:
    for seated, model in enumerate(JUDGES):
        call(monkeypatch, _jury.judge.main, results, "--model", model,
             *(["--after", ",".join(JUDGES[:seated])] if seated else []))


def jury_report(monkeypatch, results: Path, expect: int) -> dict:
    assert call(monkeypatch, _jury.main, results, "--judges", ",".join(JUDGES)) == expect
    return json.loads((results / "jury.json").read_text(encoding="utf-8"))


def test_the_answers_are_the_kinds_of_automatic_result_they_are_named_for():
    for kind, (text, called, finish_reason) in ANSWERS.items():
        run = {"id": RESTING["id"], "person": RESTING["person"], "finish_reason": finish_reason,
               "blocks": [*(SHOWN if called else []), {"type": "text", "text": text}]}
        failed = sorted(k for k, ok in sys.modules["score"].score_case(RESTING, run)["checks"].items() if not ok)
        assert failed == sorted(filter(None, kind.split("+"))), kind


def test_judges_run_in_turn_reach_the_full_jurys_outcome_through_both_scripts(tmp_path, monkeypatch, capsys):
    """Seven kinds of answer and every vote of three judges, through `judge.py` and
    `jury.py` twice: each judge run after the ones before it, and each reading everything."""
    said = {True: "t", False: "f", None: "n"}
    triples = list(itertools.product(said, repeat=len(JUDGES)))
    kinds = {f"{kind or 'pass'}-{''.join(said[v] for v in triple)}": kind for kind in ANSWERS for triple in triples}
    would_say = {(case_id, model): verdict for case_id, triple in zip(kinds, triples * len(ANSWERS), strict=True)
                 for model, verdict in zip(JUDGES, triple, strict=True)}

    write_run(tmp_path / "turn", kinds)
    in_turn_requests = seat(monkeypatch, would_say)
    read_in_turn(monkeypatch, tmp_path / "turn")
    capsys.readouterr()
    turn = jury_report(monkeypatch, tmp_path / "turn", expect=1)
    printed = capsys.readouterr().out

    write_run(tmp_path / "all", kinds)
    all_requests = seat(monkeypatch, would_say)
    for model in JUDGES:
        call(monkeypatch, _jury.judge.main, tmp_path / "all", "--model", model, "--all")
    full = jury_report(monkeypatch, tmp_path / "all", expect=1)

    for case_id in kinds:
        assert turn["outcomes"][case_id]["final"] is full["outcomes"][case_id]["final"], case_id
        assert turn["outcomes"][case_id].get("overturned", False) == full["outcomes"][case_id].get("overturned", False)
    for moved in ("overturned_to_pass", "overturned_to_fail"):
        assert turn["counts"][moved] == full["counts"][moved] > 0
    assert turn["counts"]["jury_pass"] == full["counts"]["jury_pass"]

    # An unanswered run is never sent. Of the six kinds that were answered, three fail on the
    # tool or the language, which no jury overturns; a judge can change the other three.
    answered, open_kinds, votes = 6, 3, len(triples)
    assert len(all_requests) == full["calls"]["asked"] == full["calls"]["full_jury"] == 3 * votes * answered
    assert turn["calls"]["full_jury"] == full["calls"]["full_jury"]
    # The first judge reads all 27 votes' answers of a kind, the second the 18 where the first
    # did not agree with the automatic result, the third the 12 where neither did.
    assert len(in_turn_requests) == turn["calls"]["asked"] == (27 + 18 + 12) * open_kinds
    assert turn["calls"]["by_judge"] == dict(zip(JUDGES, (27 * open_kinds, 18 * open_kinds, 12 * open_kinds), strict=True))
    assert turn["counts"]["not_sent"] == votes * (answered - open_kinds) and full["counts"]["not_sent"] == 0
    assert turn["counts"]["settled"] > 0 and full["counts"]["settled"] == 0
    # A judge that was not asked is not a missing verdict, and a full jury's splits are not all seen.
    assert turn["counts"]["incomplete"] < full["counts"]["incomplete"]
    assert turn["counts"]["disputed"] < full["counts"]["disputed"]
    assert "the disputed list below is incomplete" in printed and "judge.py --all" in printed
    assert f"asked {turn['calls']['asked']} time(s)" in printed and f"asks {turn['calls']['full_jury']}" in printed


def test_a_judge_run_again_reopens_what_its_verdict_had_settled(tmp_path, monkeypatch):
    write_run(tmp_path, {"a": ""})
    would_say = dict(zip([("a", model) for model in JUDGES], (True, False, False), strict=True))
    requests = seat(monkeypatch, would_say)
    read_in_turn(monkeypatch, tmp_path)
    assert requests == [(JUDGES[0], "a")]
    outcome = jury_report(monkeypatch, tmp_path, expect=0)["outcomes"]["a"]
    assert outcome["status"] == "settled" and outcome["final"] is True
    assert outcome["votes"] == {JUDGES[0]: True, JUDGES[1]: NOT_ASKED, JUDGES[2]: NOT_ASKED}

    would_say["a", JUDGES[0]] = False
    call(monkeypatch, _jury.judge.main, tmp_path, "--model", JUDGES[0], "--force")
    outcome = jury_report(monkeypatch, tmp_path, expect=1)["outcomes"]["a"]
    assert outcome["status"] == "incomplete" and outcome["final"] is True and outcome["missing"] == sorted(JUDGES[1:])

    read_in_turn(monkeypatch, tmp_path)
    report = jury_report(monkeypatch, tmp_path, expect=0)
    assert report["outcomes"]["a"]["status"] == "unanimous" and report["outcomes"]["a"]["final"] is False
    assert report["counts"]["overturned_to_fail"] == 1 and report["calls"] == {
        "asked": 3, "by_judge": dict.fromkeys(JUDGES, 1), "full_jury": 3}
    # The first judge's second verdict was cached, so running the three again asked only the other two.
    assert requests == [(JUDGES[0], "a"), (JUDGES[0], "a"), (JUDGES[1], "a"), (JUDGES[2], "a")]


def test_after_takes_only_judges_that_read_this_run_under_this_rubric(tmp_path, monkeypatch):
    write_run(tmp_path, {"a": ""})
    seat(monkeypatch, dict.fromkeys([("a", model) for model in JUDGES], True))
    with pytest.raises(SystemExit, match="has not judged"):
        call(monkeypatch, _jury.judge.main, tmp_path, "--model", JUDGES[1], "--after", JUDGES[0])
    call(monkeypatch, _jury.judge.main, tmp_path, "--model", JUDGES[0])
    for refused in (["--model", JUDGES[0], "--after", JUDGES[0]], ["--model", JUDGES[1], "--after", JUDGES[0], "--all"]):
        with pytest.raises(SystemExit):
            call(monkeypatch, _jury.judge.main, tmp_path, *refused)
    meta_path = _jury.judge.verdict_paths(tmp_path, JUDGES[0])[1]
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    meta_path.write_text(json.dumps({**meta, "rubric": "2026-12-08.1"}), encoding="utf-8")
    with pytest.raises(SystemExit, match="rubric 2026-12-08.1"):
        call(monkeypatch, _jury.judge.main, tmp_path, "--model", JUDGES[1], "--after", JUDGES[0])
