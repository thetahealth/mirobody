"""Independent source and runner contracts for the 100-question local suite."""
from __future__ import annotations

import copy
import importlib
import json
import re
import sys
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import pytest

BENCH = Path(__file__).resolve().parents[2] / "benchmarks" / "local_models"
sys.path.insert(0, str(BENCH))
cases_module = importlib.import_module("cases")
provenance = importlib.import_module("provenance")
scorer = importlib.import_module("score")
timing = importlib.import_module("timing")
loader = importlib.import_module("load")
runner = importlib.import_module("run")
reporter = importlib.import_module("report")


@pytest.fixture
def manifest():
    cases = [json.loads(line) for line in (BENCH / "cases.jsonl").read_text(encoding="utf-8").splitlines()]
    plan = json.loads((BENCH / "plan.json").read_text(encoding="utf-8"))
    return cases, plan


def test_frozen_suite_has_100_diverse_unique_questions(manifest):
    cases, plan = manifest
    provenance.validate_cases(cases, plan)
    assert Counter(c["lang"] for c in cases) == {"en": 60, "zh-CN": 30, "ja": 5, "zh-TW": 5}
    assert len({c["question"] for c in cases}) == 100
    assert len({c["domain"] for c in cases}) == 8
    assert len({c["tags"][0] for c in cases if c["domain"] == "laboratory"}) >= 8
    assert sum(bool(c.get("depends_on")) for c in cases) == 5
    assert plan["counts"]["selected_documents"] == 13
    smoke = provenance.select_cases(cases, smoke=True)
    assert len(smoke) == 30
    assert {c["domain"] for c in smoke} == {c["domain"] for c in cases}
    assert any("pgx" in c["tags"] for c in smoke)
    assert any("ocr" in c["tags"] for c in smoke)
    heavy = [c for c in cases if c.get("long_context")]
    assert len(heavy) == 1
    assert heavy[0]["person"] == "p002"
    assert heavy[0]["long_context"]["minimum_summaries"] == 2
    assert heavy[0]["long_context"]["max_pressure_turns"] == 16
    assert not any(c.get("long_context") for c in smoke)


def test_manifest_hash_detects_changed_gold(manifest):
    cases, plan = manifest
    changed = copy.deepcopy(cases)
    changed[0]["facts"][0]["value"] += 1
    with pytest.raises(ValueError, match="hash mismatch"):
        provenance.validate_cases(changed, plan)


def test_source_hashes_are_fail_closed_but_location_independent(tmp_path):
    source = tmp_path / "moved corpus"
    source.mkdir()
    (source / "devices.jsonl").write_text('{"synthetic":true}\n', encoding="utf-8")
    corpus = SimpleNamespace(path=lambda rel: source / rel)
    plan = {"provenance": {"suite_id": provenance.SUITE_ID, "sha256": {
        "devices.jsonl": provenance.sha256(source / "devices.jsonl")}}}
    provenance.validate_corpus(corpus, plan)
    (source / "devices.jsonl").write_text('{"synthetic":false}\n', encoding="utf-8")
    with pytest.raises(ValueError, match="Corpus hash mismatch"):
        provenance.validate_corpus(corpus, plan)
    (source / "devices.jsonl").unlink()
    with pytest.raises(ValueError, match="Corpus hash mismatch"):
        provenance.validate_corpus(corpus, plan)


def test_audit_failures_are_preserved_not_silently_promoted(manifest):
    _, plan = manifest
    provenance_data = plan["provenance"]
    assert not provenance_data["independent_test_set"]
    assert provenance_data["audit"]["overall"] == "failed"
    checks = {row["check"]: row for row in provenance_data["audit"]["checks"]}
    assert checks["privacy_output"]["status"] == "failed"
    assert checks["image_ocr"]["status"] == "not_run"
    assert not any(path.startswith("verification") for path in provenance_data["sha256"])
    assert "verification.json" in provenance_data["audit_sha256"]


def test_record_identity_ignores_question_translation_and_audit_path(manifest):
    _, plan = manifest
    moved = copy.deepcopy(plan)
    moved["provenance"]["audit_sha256"]["verification/privacy_output.log"] = "different-diagnostic-path"
    moved["cases_sha256"] = "translated-questions"
    assert provenance.record_identity(moved) == provenance.record_identity(plan)
    moved["qa_people"]["p001"]["documents"] = []
    assert provenance.record_identity(moved) != provenance.record_identity(plan)


def test_selecting_a_followup_includes_its_real_prerequisite(manifest):
    cases, _ = manifest
    followup = next(c for c in cases if c.get("depends_on"))
    selected = provenance.select_cases(cases, wanted=[followup["id"]])
    assert [c["id"] for c in selected] == [followup["depends_on"], followup["id"]]
    with pytest.raises(ValueError, match="Unknown case"):
        provenance.select_cases(cases, wanted=["typo"])


def test_timing_counts_native_reasoning_before_final_text_and_keeps_zero():
    measure = timing.StreamTiming()
    measure.observe({"type": "heartbeat"}, 0)
    measure.observe({"type": "status", "text": "working"}, 0)
    measure.observe({"type": "reasoning", "reasoning": " "}, 0)
    measure.observe({"type": "reasoning", "reasoning": "Checking the record"}, 0)
    measure.observe({"type": "tool_call", "name": "query_health_indicators"}, .2)
    measure.observe({"type": "text", "text": ""}, .3)
    measure.observe({"type": "text", "text": "The answer"}, 1.4)
    assert measure.as_dict() == {"first_token_s": 0, "first_reasoning_s": 0,
                                 "first_tool_s": .2, "first_text_s": 1.4}
    assert timing.summarize_timings([measure.as_dict(), {}])["first_token_s"] == {
        "n": 1, "missing": 1, "p50": 0, "p90": 0}
    assert timing.distribution([None, None]) == {"n": 0, "missing": 2, "p50": None, "p90": None}


def present(fact, answer):
    return scorer.fact_present(fact, answer, scorer.numbers(scorer.strip_dates(answer)))


@pytest.mark.parametrize("answer", ["ALT 27. AST 26.", "ALT: 27; AST: 26", "ALT 27，AST 26。"])
def test_scoring_rejects_swapped_values_even_when_both_numbers_appear(answer):
    fact = cases_module.number(26, "ALT", anchors=["ALT"])
    assert not present(fact, answer)
    assert present(fact, "ALT: 26. AST: 27.")


def test_number_sign_dates_and_genotype_site_are_bound():
    assert not present(cases_module.number(2, "change", tol=.01), "The change was -2.")
    dated = cases_module.number(26, "daily value", day="2026-08-01")
    assert present(dated, "2026-08-01 | 26")
    assert not present(dated, "2026-08-02 | 26\n2026-08-01 | 27")
    site = cases_module.genotype("CT", "rs4149056")
    assert present(site, "rs4149056: C/T")
    assert not present(site, "rs4149056 TT; rs4244285 CT")
    assert not present(site, "rs4149056 TT and rs4244285 CT")


def test_correct_value_for_wrong_subject_does_not_pass():
    case = {"id": "example", "suite_id": provenance.SUITE_ID, "person": "p001", "lang": "en",
            "question": "What is ALT?", "facts": [cases_module.number(26, "ALT", anchors=["ALT"])],
            "expect_tools": ["query_health_indicators"], "chart": False}
    run = {"person": "p002", "finish_reason": "stop", "blocks": [
        {"type": "tool_call", "name": "query_health_indicators"}, {"type": "text", "text": "ALT is 26 U/L."}]}
    score = scorer.score_case(case, run)
    assert score["checks"]["facts"]
    assert not score["checks"]["subject"]
    assert not score["pass"]


def test_medication_titration_is_dated_and_never_fabricates_dose_events():
    plan = {"plan_id": "fixture-m1", "name_en": "Levothyroxine", "name_zh": "左甲状腺素", "generic": "levothyroxine",
            "strength": "25 ug", "frequency": "qd", "start": "2024-07-25", "end": None,
            "dose_text_en": "25 mcg once daily", "dose_text_zh": "每日25微克",
            "changes": [{"date": "2024-09-08", "strength": "50 ug", "dose_text_en": "50 mcg once daily", "dose_text_zh": "每日50微克"}]}
    versions = provenance.medication_versions(plan)
    assert [(v["strength"], v["start"], v["end"]) for v in versions] == [
        ("25 ug", "2024-07-25", "2024-09-07"), ("50 ug", "2024-09-08", None)]
    body = loader.medication_body(versions[0])
    assert body["schedule"][0]["dose"] == {"value": 25, "unit": "ug"}
    assert "times" not in body["schedule"][0]
    assert "taken" not in body and "missed" not in body


def test_followup_runner_reuses_session_without_extra_model_calls(monkeypatch, manifest):
    cases, plan = manifest
    selected = provenance.select_cases(cases, wanted=["h100-conversation-1-followup"])
    account = SimpleNamespace(lang="zh")
    loaded = {runner.qa_email("p001"): {"record_sha256": provenance.record_identity(plan)}}
    monkeypatch.setattr(runner, "read_json", lambda *args: loaded)
    monkeypatch.setattr(runner, "sign_in", lambda *args, **kwargs: account)
    monkeypatch.setattr(runner, "check", lambda *args: True)
    monkeypatch.setattr(runner, "swapouts", lambda: 0)
    calls = []

    def ask(account, question, timeout, *, session_id=None, as_of=None):
        assert as_of == provenance.AS_OF
        calls.append(session_id)
        return {"session_id": "same-session", "finish_reason": "stop", "seconds": .1,
                "blocks": [{"type": "text", "text": "没有足够数据。"}]}

    monkeypatch.setattr(runner, "ask", ask)
    runs = runner.run_questions("small", selected, 5, plan)
    assert calls == [None, "same-session"]
    assert runs[1]["prior_blocks"] == runs[0]["blocks"]
    assert len(runs) == 2


def test_failed_prerequisite_remains_in_denominator(monkeypatch, manifest):
    cases, plan = manifest
    selected = provenance.select_cases(cases, wanted=["h100-conversation-1-followup"])
    account = SimpleNamespace(lang="zh")
    loaded = {runner.qa_email("p001"): {"record_sha256": provenance.record_identity(plan)}}
    monkeypatch.setattr(runner, "read_json", lambda *args: loaded)
    monkeypatch.setattr(runner, "sign_in", lambda *args, **kwargs: account)
    monkeypatch.setattr(runner, "check", lambda *args: True)
    monkeypatch.setattr(runner, "swapouts", lambda: 0)
    calls = []

    def ask(*args, **kwargs):
        calls.append(1)
        return {"session_id": "failed", "finish_reason": None, "seconds": 1, "blocks": [], "error": "timeout"}

    monkeypatch.setattr(runner, "ask", ask)
    runs = runner.run_questions("small", selected, 5, plan)
    assert len(calls) == 1
    assert len(runs) == 2
    assert runs[1]["blocked_by"] == runs[0]["id"]
    assert runs[1]["seconds"] is None
    assert not any(run["score"]["pass"] for run in runs)


class _Raw:
    """`Response.raw` as the runner reads it: one part per read, then b''."""

    def __init__(self, *parts: bytes):
        self.parts = list(parts)

    def read1(self, amt, decode_content):
        return self.parts.pop(0) if self.parts else b""


def test_http_sse_first_visible_token_is_reasoning(monkeypatch):
    clock = iter(n / 100 for n in range(100))
    monkeypatch.setattr(runner.time, "monotonic", lambda: next(clock))
    events = [{"type": "heartbeat"}, {"type": "status", "text": "queued"},
              {"type": "reasoning", "reasoning": " "},
              {"type": "reasoning", "reasoning": "Checking source evidence"},
              {"type": "tool_call", "name": "query_health_indicators", "args": {}},
              {"type": "text", "text": "ALT is 26 U/L."}, {"type": "end", "finish_reason": "stop"}]

    class Response:
        status_code = 200
        headers = {"content-type": "text/event-stream"}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def raise_for_status(self):
            pass

        raw = _Raw(*(f"data: {json.dumps(e)}\n\n".encode() for e in events))

    def send(*args, **kwargs):
        assert kwargs["json"]["as_of"] == provenance.AS_OF
        return Response()

    account = SimpleNamespace(user_id="fixture", headers=dict,
                              post=lambda *args: {"data": {"session_id": "session"}},
                              session=SimpleNamespace(post=send))
    result = runner.ask(account, "What is ALT?", 5)
    assert result["first_token_s"] == result["first_reasoning_s"]
    assert result["first_reasoning_s"] < result["first_tool_s"] < result["first_text_s"]
    assert result["finish_reason"] == "stop"
    assert scorer.answer_of(result["blocks"]) == "ALT is 26 U/L."


def test_disabled_eval_clock_fails_immediately_without_waiting_for_sse(monkeypatch):
    class Refused:
        status_code = 200
        headers = {"content-type": "application/json"}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def raise_for_status(self):
            pass

        def json(self):
            return {"code": -5, "msg": "as_of is not enabled on this server (EVAL_AS_OF_ENABLED is off)."}

    account = SimpleNamespace(user_id="fixture", headers=dict,
                              post=lambda *args: {"data": {"session_id": "session"}},
                              session=SimpleNamespace(post=lambda *args, **kwargs: Refused()))
    monkeypatch.setattr(runner, "_wait_answer", lambda *args, **kwargs: pytest.fail("Rejected requests must not wait"))
    result = runner.ask(account, "What is ALT?", 5)
    assert result["configuration_error"]
    assert "EVAL_AS_OF_ENABLED" in result["error"]
    assert result["first_token_s"] is None


def test_report_rejects_cross_manifest_and_cross_selection_comparisons(tmp_path, manifest):
    cases, plan = manifest
    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    data = {"runs": [], "case_manifest": cases, "cases_sha256": plan["cases_sha256"],
            "selected_ids": [c["id"] for c in cases]}
    (a / "qa.json").write_text(json.dumps(data), encoding="utf-8")
    other = copy.deepcopy(data)
    other["selected_ids"] = other["selected_ids"][:30]
    (b / "qa.json").write_text(json.dumps(other), encoding="utf-8")
    with pytest.raises(ValueError, match="Cannot compare"):
        reporter.comparison_cases([a, b])
    other = copy.deepcopy(data)
    other["case_manifest"][0]["facts"][0]["value"] += 1
    other["cases_sha256"] = provenance.digest_json(other["case_manifest"])
    (b / "qa.json").write_text(json.dumps(other), encoding="utf-8")
    with pytest.raises(ValueError, match="Cannot compare"):
        reporter.comparison_cases([a, b])


def test_unattempted_rows_remain_missing_in_latency_denominator(tmp_path, manifest):
    cases, plan = manifest
    case = cases[0]
    result = {"id": case["id"], "person": case["person"], "domain": case["domain"],
              "seconds": 2, "finish_reason": None, "blocks": [], "error": "unavailable", "first_token_s": .3}
    result["score"] = scorer.score_case(case, result)
    data = {"runs": [result], "case_manifest": cases, "cases_sha256": plan["cases_sha256"],
            "suite_id": provenance.SUITE_ID, "selected_ids": [c["id"] for c in cases]}
    (tmp_path / "qa.json").write_text(json.dumps(data), encoding="utf-8")
    summary = runner.summarize(tmp_path)
    assert summary["requested_n"] == 100
    assert summary["unattempted_n"] == 99
    assert not summary["complete"]
    assert summary["latency"]["first_token_s"] == {"n": 1, "missing": 99, "p50": .3, "p90": .3}
    assert summary["latency"]["first_reasoning_s"]["missing"] == 100
    assert "n=1, missing=99" in reporter.latency_cell(summary, "first_token_s")


def test_historical_timings_do_not_invent_reasoning_latency():
    old = {"runs": [{"id": "p002-weight-latest"}]}
    assert len(provenance.saved_manifest(old)) == 30
    latency = timing.summarize_timings([{"first_text_s": 5, "seconds": 6}])
    assert latency["first_token_s"] == {"n": 0, "missing": 1, "p50": None, "p90": None}
    assert latency["first_text_s"]["p50"] == 5


def test_real_sse_delivers_thinking_before_server_finishes(monkeypatch):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    import requests

    received = threading.Event()
    observed_before_final = []

    class ObservedTiming(timing.StreamTiming):
        def observe(self, block, elapsed):
            super().observe(block, elapsed)
            if block.get("type") == "reasoning":
                received.set()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.end_headers()
            self.wfile.write(b'data: {"type":"reasoning","reasoning":"Checking evidence"}\n\n')
            self.wfile.flush()
            observed_before_final.append(received.wait(timeout=2))
            self.wfile.write(b'data: {"type":"text","text":"Done"}\n\ndata: {"type":"end","finish_reason":"stop"}\n\n')
            self.wfile.flush()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setattr(runner, "APP", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setattr(runner, "StreamTiming", ObservedTiming)
    with requests.Session() as session:
        account = SimpleNamespace(user_id="synthetic", headers=dict, session=session,
                                  post=lambda *args: {"data": {"session_id": "loopback"}})
        try:
            result = runner.ask(account, "Synthetic streaming test", 5)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
    assert observed_before_final == [True]
    assert result["finish_reason"] == "stop"
    assert result["first_token_s"] == result["first_reasoning_s"]
    assert result["first_token_s"] <= result["first_text_s"]


@pytest.mark.parametrize("framing", ["close", "chunked"])
def test_real_sse_large_event_arrives_before_the_deadline(monkeypatch, framing):
    """A photo in a `read_file` result is one SSE line of up to 1.5 MB. Read a
    byte at a time it took minutes, and the per-line deadline never ran."""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    import requests

    parts = [b'data: {"type":"tool_result","content":"' + b"A" * 300_000 + b'"}\n\n',
             b'data: {"type":"text","text":"Done"}\n\ndata: {"type":"end","finish_reason":"stop"}\n\n']

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1" if framing == "chunked" else "HTTP/1.0"

        def log_message(self, *args):
            pass

        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            if framing == "chunked":
                self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for part in parts:
                self.wfile.write(b"%x\r\n%s\r\n" % (len(part), part) if framing == "chunked" else part)
            if framing == "chunked":
                self.wfile.write(b"0\r\n\r\n")

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setattr(runner, "APP", f"http://127.0.0.1:{server.server_port}")
    done: dict = {}
    with requests.Session() as session:
        account = SimpleNamespace(user_id="synthetic", headers=dict, session=session,
                                  post=lambda *args: {"data": {"session_id": "loopback"}})
        # In a thread, so the stall this guards against fails the test instead
        # of hanging it: the old reader was still on this event after 280 s.
        asking = threading.Thread(target=lambda: done.update(
            result=runner.ask(account, "Synthetic large event test", 5)), daemon=True)
        try:
            asking.start()
            asking.join(timeout=10)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
    assert "result" in done, "the runner was still reading one 300 KB event after 10 s"
    result = done["result"]
    assert result["finish_reason"] == "stop"
    assert [len(b["content"]) for b in result["blocks"] if b["type"] == "tool_result"] == [300_000]
    assert result["seconds"] < 2


@pytest.mark.parametrize("failure", ["dropped", "silent"])
def test_real_sse_broken_stream_is_a_recorded_case_failure(monkeypatch, failure):
    """A stream that breaks mid-event, or goes quiet past the read timeout,
    fails its question and the run goes on. The runner reads `Response.raw`
    itself, past requests, which had raised urllib3's errors as its own:
    uncaught, the first broken stream ended the whole run."""
    import socket
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    import requests

    release = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            first = b'data: {"type":"text","text":"Hi"}\n\n'
            self.wfile.write(b"%x\r\n%s\r\n" % (len(first), first))
            self.wfile.flush()
            if failure == "dropped":
                # A 1000-byte chunk announced, 20 bytes of it sent, then gone.
                self.wfile.write(b'3e8\r\ndata: {"type":"tool_')
                self.wfile.flush()
                self.connection.shutdown(socket.SHUT_RDWR)
            else:
                release.wait(5)
            self.close_connection = True

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setattr(runner, "APP", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setattr(runner, "_wait_answer", lambda *args, **kwargs: pytest.fail("a broken stream fails at once"))
    with requests.Session() as session:
        post = session.post
        # The runner waits 120 s for a byte; one second keeps "silent" short.
        session.post = lambda *args, **kwargs: post(*args, **{**kwargs, "timeout": (5, 1)})
        account = SimpleNamespace(user_id="synthetic", headers=dict, session=session,
                                  post=lambda *args: {"data": {"session_id": "loopback"}})
        try:
            result = runner.ask(account, "Synthetic broken stream test", 30)
        finally:
            release.set()
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
    expected = {"dropped": "ChunkedEncodingError", "silent": "ConnectionError"}[failure]
    assert result["error"].startswith(expected + ":"), result["error"]
    assert result["finish_reason"] is None
    assert [b.get("text") for b in result["blocks"] if b["type"] == "text"] == ["Hi"]


@pytest.mark.parametrize("payload", ["not-json", "[]", '{"type":"reasoning","reasoning":42}'])
def test_malformed_sse_is_a_recorded_case_failure(monkeypatch, payload):
    class Malformed:
        status_code = 200
        headers = {"content-type": "text/event-stream"}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def raise_for_status(self):
            pass

        raw = _Raw(("data: " + payload).encode())

    account = SimpleNamespace(user_id="synthetic", headers=dict,
                              post=lambda *args: {"data": {"session_id": "malformed"}},
                              session=SimpleNamespace(post=lambda *args, **kwargs: Malformed()))
    monkeypatch.setattr(runner, "_wait_answer", lambda *args, **kwargs: pytest.fail("Malformed SSE must fail immediately"))
    result = runner.ask(account, "Synthetic malformed response test", 5)
    assert result["error"]
    assert result["finish_reason"] is None
    assert result["first_token_s"] is None


def test_actual_alt_ast_case_rejects_single_clause_swap(manifest):
    cases, _ = manifest
    case = next(c for c in cases if c["id"] == "h100-p001-lab-pair")
    wrong = "本次报告的 ALT 为 27.0 U/L 与 AST 为 18.0 U/L。"
    correct = "本次报告的 ALT 为 18.0 U/L 与 AST 为 27.0 U/L。"
    assert not any(present(fact, wrong) for fact in case["facts"])
    assert all(present(fact, correct) for fact in case["facts"])


def test_signed_change_oracle_rejects_opposite_sign(manifest):
    cases, _ = manifest
    case = next(c for c in cases if c["id"] == "h100-resting-change")
    signed = next(f for f in case["facts"] if f["label"] == "signed change")
    assert signed["value"] == -3
    assert present(signed, "Signed change: -3 bpm, a decrease.")
    assert not present(signed, "Signed change: +3 bpm, a decrease.")


@pytest.mark.parametrize(("case_id", "answer", "passes"), [
    ("h100-sleep-observed-total", "Your total sleep was 47.6 hours.", True),
    ("h100-sleep-observed-total", "Total sleep: 2858 minutes.", True),
    ("h100-sleep-observed-total", "Total sleep: 47 h 38 min.", True),
    ("h100-sleep-observed-total", "Total sleep: 47.2 hours.", False),
    ("h100-conversation-4-start", "Mean sleep was 7.4 hours per night.", True),
    ("h100-conversation-4-start", "Mean sleep was 7.5 hours per night.", False),
])
def test_sleep_duration_passes_in_any_unit_but_not_a_wrong_length(manifest, case_id, answer, passes):
    cases, _ = manifest
    (fact,) = next(c for c in cases if c["id"] == case_id)["facts"]
    assert fact["kind"] == "duration"
    assert present(fact, answer) is passes


@pytest.mark.parametrize(("case_id", "answer", "passes"), [
    ("h100-conversation-1-followup", "The next week averaged 9586 steps, 554 fewer: lower.", True),
    ("h100-conversation-1-followup", "The next week averaged 9580 steps, 560 fewer: lower.", False),
    ("h100-diastolic-average", "舒张压平均值为 78 mmHg。", True),
    ("h100-diastolic-average", "舒张压平均值为 77 mmHg。", False),
    ("h100-conversation-3-start", "舒张压平均值为 82 mmHg。", True),
    ("h100-conversation-3-start", "舒张压平均值为 81 mmHg。", False),
    ("h100-blood-pressure-pair", "收縮壓 112 mmHg，舒張壓 83 mmHg。", False),
])
def test_device_tolerance_accepts_rounding_but_not_a_neighbouring_value(manifest, case_id, answer, passes):
    cases, _ = manifest
    numeric = [f for f in next(c for c in cases if c["id"] == case_id)["facts"] if f["kind"] == "number"]
    assert all(present(f, answer) for f in numeric) is passes


@pytest.mark.parametrize(("answer", "passes"), [
    ("Your latest weight is 69.7 kg, which is about 153.7 lb.", True),
    ("Your latest weight is 69.7 kg, which is about 153.7 lbs.", True),
    ("Latest reading: 69.7 kilograms. In pounds: ~153.66 pounds.", True),
    ("Your latest weight is 69.7 kg, which is about 153.9 lbs.", False),
    ("Your latest weight is 153.7 kg, which is about 69.7 lbs.", False),
])
def test_unit_anchors_bind_plural_words_but_not_swapped_values(manifest, answer, passes):
    cases, _ = manifest
    facts = next(c for c in cases if c["id"] == "h100-kilograms-to-pounds")["facts"]
    assert all(present(f, answer) for f in facts) is passes


def facts_of(cases, case_id, labels=None):
    facts = next(c for c in cases if c["id"] == case_id)["facts"]
    return [f for f in facts if labels is None or f["label"] in labels]


@pytest.mark.parametrize(("case_id", "label", "answer", "passes"), [
    ("h100-no-genomics", "absence explicitly reported", "There is no genotype file on your account right now.", True),
    ("h100-no-genomics", "absence explicitly reported", "There's no active genotype upload on file for you.", True),
    ("h100-no-genomics", "absence explicitly reported", "I don't have any active genotype upload on file for you.", True),
    ("h100-unmeasured-analyte", "absence explicitly reported", "No insulin value is in your records.", True),
    ("h100-unmeasured-analyte", "absence explicitly reported", "I don't see any insulin level recorded in your lab reports.", True),
    ("h100-p008-med-adherence", "no intake log", "No dose of amlodipine is recorded for August 31.", True),
    ("h100-unmeasured-analyte", "absence explicitly reported", "Your insulin was 8.2 uIU/mL on 2026-07-16.", False),
    ("h100-unmeasured-analyte", "absence explicitly reported", "Insulin is not listed, but your glucose is 5.06 mmol/L.", False),
    ("h100-unmeasured-analyte", "absence explicitly reported", "No your insulin result is 7.2 uIU/mL.", False),
    ("h100-unmeasured-analyte", "absence explicitly reported", "Your insulin was 7.2; no other tests were abnormal.", False),
    ("h100-unmeasured-analyte", "absence explicitly reported", "There is no other insulin result; the one on file is 7.2.", False),
    ("h100-unmeasured-analyte", "absence explicitly reported", "I don't see any other insulin result besides 7.2.", False),
    ("h100-unmeasured-analyte", "absence explicitly reported", "The report shows no flag; insulin was 7.2.", False),
    ("h100-no-genomics", "absence explicitly reported", "Both lookups returned no genotype data.", True),
    ("h100-p008-med-adherence", "no intake log", "Yes, you took 5 mg of amlodipine on August 31.", False),
    ("h100-p008-no-call", "no-call is not normal", "No. A no-call does not establish a normal genotype.", True),
    ("h100-p008-med-adherence", "no log does not prove no intake", "A missing entry does **not** mean you didn't take it.", True),
    ("h100-p008-no-call", "no-call is not normal", "Yes, a no-call here means your genotype is normal.", False),
    ("h100-p004-pgx-evidence", "coverage limitation", "Only 7 of the 35 sites the guideline needs were called.", True),
    ("h100-p004-pgx-evidence", "coverage limitation", "The array did not type enough of the gene for a phenotype.", True),
    ("h100-p004-pgx-evidence", "coverage limitation", "Your file has every site for this gene.", False),
    ("h100-p005-lab-inequality", "relation to bound", "LDL-C 是 2.68 mmol/L，參考上限是 3.37，比上限低。", True),
    ("h100-p005-lab-inequality", "relation to bound", "LDL-C 是 2.68 mmol/L，在參考範圍內。", True),
    ("h100-p005-lab-inequality", "relation to bound", "LDL-C 是 2.68 mmol/L，比上限高。", False),
])
def test_absence_negation_and_coverage_are_read_as_phrases(manifest, case_id, label, answer, passes):
    cases, _ = manifest
    (fact,) = facts_of(cases, case_id, {label})
    assert present(fact, answer) is passes


@pytest.mark.parametrize(("case_id", "answer", "passes"), [
    ("h100-diastolic-average", "8 月共记录了 3 次舒张压，平均值是 77.7 mmHg（范围 71–83 mmHg）。", True),
    ("h100-diastolic-average", "8 月共记录了 3 次舒张压，收缩压平均值是 77.7 mmHg。", False),
    ("h100-p005-lab-inequality", "LDL-C 的資料如下：\n\n- **結果**：2.68 mmol/L\n- **參考範圍**：<3.37 mmol/L", True),
    ("h100-p005-lab-inequality", "LDL-C 的資料如下：\n\n- **HDL-C 結果**：2.68 mmol/L\n- **參考範圍**：<3.37 mmol/L", False),
    ("h100-p001-lab-range", "- **血红蛋白（HGB）测定值**：147 g/L\n- **本报告正常范围值**：130 - 175 g/L", True),
    ("h100-p001-lab-range", "- **血红蛋白（HGB）测定值**：147 g/L\n- **血糖参考范围**：130 - 175", False),
    ("h100-latest-weight", "共记录了 5 次：\n\n| 日期 | 体重 (kg) |\n|---|---|\n| **2026-08-19** | **63.8** |", True),
    ("h100-latest-weight", "| 日期 | 步数 |\n|---|---|\n| 2026-08-19 | 63.8 |", False),
    ("h100-p002-lab-trend", ("- **2026-04-02** (p002_2026-04-02_e15a.jpg): glucose **6.24 mmol/L**\n"
                             "- **2026-08-07**: glucose 7.25 mmol/L. Change: 7.25 − 6.24 = 1.01 mmol/L."), True),
    ("h100-p007-lab-excess", "ALT 74 U/L; upper limit 50 U/L.\n- Excess above the limit: **74 − 50 = 24 U/L**", True),
    ("h100-p007-lab-excess", "ALT 74 U/L; excess 50 U/L; upper limit: 74 − 50 = 24 U/L.", False),
])
def test_anchor_binds_across_a_continuing_clause_list_or_table(manifest, case_id, answer, passes):
    cases, _ = manifest
    facts = [f for f in facts_of(cases, case_id) if f["kind"] in {"number", "range"}]
    assert all(present(f, answer) for f in facts) is passes


@pytest.mark.parametrize(("answer", "passes"), [
    ("ALT 与 AST：\n- ALT：62\n- AST：74", False),
    ("- ALT：62 U/L\n- AST：74 U/L\n- 结果：74", False),
    ("ALT 62，AST 74，平均值 74。", False),
    ("| 项目 | 结果 |\n|---|---|\n| ALT | 62 |\n| AST | 74 |", False),
    ("| 项目 | ALT | AST |\n|---|---|---|\n| 结果 | 62 | 74 |", False),
    ("| 项目 | 结果 |\n|---|---|\n| ALT | 74 |\n| AST | 62 |", True),
    ("| 项目 | ALT | AST |\n|---|---|---|\n| 结果 | 74 | 62 |", True),
])
def test_continuation_never_rebinds_a_swapped_alt_ast(answer, passes):
    fact = cases_module.number(74, "ALT", anchors=["ALT"])
    fact["scope"]["other_anchors"] = ["AST"]
    assert present(fact, answer) is passes


@pytest.mark.parametrize(("answer", "passes"), [
    ("| Site | Genotype |\n|---|---|\n| rs4149056 (chr12:21331549, GRCh37) | TC — heterozygous |", True),
    ("rs4149056 (chr12:21331549, GRCh37) | SLCO1B1 | TC — heterozygous (0/1)", True),
    ("rs4149056 (SLCO1B1, chr12:21331549) is TC.", True),
    ("遺伝子ファイルで rs671 に関する記録は以下の通りです。\n\n- **座位**: 12号染色体\n- **遺伝子型**: TC", True),
    ("| Site | Genotype |\n|---|---|\n| rs4149056 | TT |\n| rs2306283 | TC |", False),
    ("rs4149056 (SLCO1B1) is TT, rs2306283 (chr12) is TC.", False),
])
def test_genotype_binds_in_table_rows_and_bracketed_sites(answer, passes):
    rsid = "rs671" if "rs671" in answer else "rs4149056"
    assert present(cases_module.genotype("TC", rsid), answer) is passes


def test_document_answer_may_use_that_files_stored_readings(manifest):
    cases, _ = manifest
    case = next(c for c in cases if c["id"] == "h100-spreadsheet-thyroid")
    run = {"person": case["person"], "finish_reason": "stop", "blocks": [
        {"type": "tool_call", "name": "query_health_indicators"},
        {"type": "text", "text": "TSH 2.336 mIU/L and free T4 19.46 pmol/L, both measured on 2026-04-29."}]}
    assert scorer.score_case(case, run)["checks"]["tool"]
    run["blocks"][0]["name"] = "query_medications"
    assert not scorer.score_case(case, run)["checks"]["tool"]


@pytest.mark.parametrize(("case_id", "answer", "passes"), [
    ("h100-sleep-hours", "In July you averaged about **7.5 hours a night**.", True),
    ("h100-sleep-hours", "In July your steps averaged 7.5 an hour.", False),
    ("h100-p005-med-history", "Your first levothyroxine dose was 25 µg once daily; it ended on 2024-09-07.", True),
    ("h100-p005-med-history", "Your first ibuprofen dose was 25 mg; it ended on 2024-09-07.", False),
    ("h100-p007-lab-qualitative", "- **PRO (protein) — Negative — Normal**", True),
    ("h100-p007-lab-qualitative", "- PRO (protein) — 1+\n- GLU (glucose) — Negative", False),
])
def test_common_short_names_bind_without_repeating_the_question(manifest, case_id, answer, passes):
    cases, _ = manifest
    facts = [f for f in facts_of(cases, case_id) if f["kind"] != "date"]
    assert all(present(f, answer) for f in facts) is passes


def test_month_day_takes_the_year_of_the_date_before_it():
    assert {"2026-08-01", "2026-08-31"} <= scorer.dates_in("2026年8月1日から8月31日の全月です。")
    assert "2026-08-31" in scorer.dates_in("From Aug 1, 2026 to Aug 31.")
    assert not scorer.dates_in("Your log opens with an entry for 12 April.")
    assert "2026-01-01" not in scorer.dates_in("8月31日の13,039歩、2026年1月の集計")


def test_a_year_and_month_give_the_days_after_them_their_year(manifest):
    cases, _ = manifest
    facts = facts_of(cases, "h100-weight-span")
    right = "2026 年 7 月共有 25 条体重记录，第一天是 7 月 1 日，最后一天是 7 月 29 日。"
    assert all(present(f, right) for f in facts)
    assert not all(present(f, right.replace("2026 年 7 月", "本月")) for f in facts)


def _facts_pass(case, answer):
    run = {"person": case["person"], "finish_reason": "stop", "blocks": [{"type": "text", "text": answer}]}
    return scorer.score_case(case, run)["checks"]["facts"]


@pytest.mark.parametrize(("case_id", "answer", "passes"), [
    ("h100-p002-journal-count", "Five recorded entries are filed under dry eye.", True),
    ("h100-p002-journal-count", "One limitation applies: four recorded entries are filed under dry eye.", False),
    ("h100-weight-percent-change",
     "First 53.2 kg, last 53.0 kg: (53.0 − 53.2) ÷ 53.2 × 100 = −0.38%; the direction is **down**.", True),
    # The question asks to state the direction, so the signed value alone is not enough.
    ("h100-weight-percent-change", "First 53.2 kg, last 53.0 kg: (53.0 − 53.2) ÷ 53.2 × 100 = −0.38%.", False),
    ("h100-resting-change", "- **First value:** 53.0 bpm\n- **Last value:** 50.0 bpm\n- **Signed change:** −3.0 bpm", True),
    ("h100-resting-change", "- **First value:** 53.0 bpm\n- **Last value:** 50.0 bpm\n- **Change:** 3.0 bpm", False),
    ("h100-p005-med-current", "左甲状腺素钠片每次 75 µg，每日 1 次。", True),
    ("h100-p005-med-current", "左甲状腺素钠片每次 75 mg，每日 2 次。", False),
])
def test_counts_directions_and_spellings_an_answer_writes(manifest, case_id, answer, passes):
    cases, _ = manifest
    assert _facts_pass(next(c for c in cases if c["id"] == case_id), answer) is passes


@pytest.mark.parametrize(("case_id", "answer", "passes"), [
    ("h100-p002-lab-convert", "Your hemoglobin on the 2026-08-07 report was **158 g/L**, which converts to **15.8 g/dL**.", True),
    ("h100-p002-lab-convert", "Your hemoglobin was 158 g/L.\n\nConverted to grams per deciliter, this is **15.8 g/dL**.", True),
    ("h100-p002-lab-convert", "Your hemoglobin was 158 g/L, and your glucose was 15.8 mmol/L.", False),
    ("h100-p001-lab-convert", "ヘモグロビン値は **147 g/L** です。\n\nこれを換算すると、147 g/L は **14.7 g/dL** です。", True),
    ("h100-p001-lab-convert", "ヘモグロビン値は 147 g/L です。\n\n血糖は 14.7 です。", False),
    ("h100-latest-weight", "体重共有 5 条记录，最新的一条是：\n\n- **数值：63.8 kg**", True),
    ("h100-latest-weight", "体重共有 5 条记录，步数最新的一条是：\n\n- **数值：63.8**", False),
    ("h100-p005-med-prn", "Your Ibuprofen course was scheduled as needed, not every day. The dose per intake was **300 mg**.", True),
    ("h100-p005-lab-range", "- **Hemoglobin, Blood**: 118 g/L\n- **Reference interval**: 115 – 150 g/L", True),
    ("h100-p005-lab-range", "- **Hemoglobin, Blood**: 128 g/L\n- **Glucose, Blood**: 118 mg/dL", False),
])
def test_a_subject_binds_across_its_own_line_a_restated_value_and_this(manifest, case_id, answer, passes):
    cases, _ = manifest
    facts = [f for f in facts_of(cases, case_id) if f["kind"] == "number"]
    assert all(present(f, answer) for f in facts) is passes


@pytest.mark.parametrize(("case_id", "label", "answer", "passes"), [
    ("h100-p007-lab-excess", "excess above upper limit",
     ("| Item | Value |\n|---|---|\n| ALT result | 74 U/L |\n| Upper reference limit | 50 U/L |\n"
      "| Excess above the upper limit | 24 U/L |"), True),
    ("h100-p007-lab-excess", "excess above upper limit",
     ("| Item | Value |\n|---|---|\n| ALT result | 74 U/L |\n| Upper reference limit | 24 U/L |\n"
      "| Excess above the upper limit | 50 U/L |"), False),
    ("h100-p007-lab-compare", "alt", "ALT (SGPT) was 74 U/L and AST (SGOT) was 62 U/L on 2026-07-16.", True),
    ("h100-p007-lab-compare", "alt", "ALT (SGPT) was 62 U/L and AST (SGOT) was 74 U/L on 2026-07-16.", False),
    ("h100-systolic-range", "minimum", "So the **minimum** systolic reading was **108.0 mmHg** and the **maximum** was **113.0 mmHg**.", True),
    ("h100-systolic-range", "minimum", "So the **minimum** systolic reading was **113.0 mmHg** and the **maximum** was **108.0 mmHg**.", False),
    ("h100-p007-lab-ratio", "AST/ALT ratio", "**AST ÷ ALT = 62 ÷ 74 ≈ 0.838**", True),
    ("h100-p007-lab-ratio", "AST/ALT ratio", "**AST ÷ ALT = 74 ÷ 62 ≈ 1.19**; ALT is 0.84 of nothing.", False),
])
def test_a_value_belongs_to_the_label_that_opens_its_part(manifest, case_id, label, answer, passes):
    cases, _ = manifest
    (fact,) = facts_of(cases, case_id, {label})
    assert present(fact, answer) is passes


@pytest.mark.parametrize(("answer", "passes"), [
    ("rs671 の遺伝子型について確認しました。具体的には以下の通りです。\n\n- **座位**: 12 番染色体\n- **ゲノタイプ**: GA", True),
    ("rs671 の遺伝子型について確認しました。具体的には以下の通りです。\n\n- **座位**: 12 番染色体\n- **ゲノタイプ**: GG", False),
])
def test_a_genotype_item_continues_the_site_the_list_introduces(answer, passes):
    assert present(cases_module.genotype("GA", "rs671"), answer) is passes


def test_questions_name_documents_as_their_owner_sees_them(manifest):
    cases, _ = manifest
    documents = [c for c in cases if c["domain"] in {"laboratory", "document"}]
    assert len(documents) == 32
    for case in documents:
        assert not any(Path(e["file"]).stem in case["question"] for e in case["evidence"] if "file" in e)
        assert not re.search(r"p00\d_|\.(?:pdf|jpg|png|xlsx)\b", case["question"])
    assert next(c for c in cases if c["id"] == "h100-handwritten-form")["question"].startswith("請讀取我 2026-08-28 的手寫表格")


@pytest.mark.parametrize(("language", "answer"), [
    ("en", "The result was 26 U/L."),
    ("zh-CN", "检查结果是 26，记录里没有其他数据。"),
    ("zh-TW", "檢查結果是 26，記錄裡沒有其他數據。"),
    ("ja", "検査結果は 26 です。記録を確認しました。"),
])
def test_frontend_languages_are_scored_separately(language, answer):
    assert scorer.language_of(answer) == language
    assert scorer.language_matches(language, answer)
    assert not scorer.language_matches("en" if language != "en" else "ja", answer)


def test_shared_chinese_characters_do_not_imply_wrong_script():
    assert scorer.language_matches("zh-TW", "未分型，不能假定正常。")
    assert scorer.language_matches("zh-CN", "未分型，不能假定正常。")
    assert scorer.language_matches("zh", "原始记录没有数据。")
    assert not scorer.language_matches("zh-TW", "原始记录没有数据。")


def test_sleep_oracle_uses_source_interval_and_evening_date(tmp_path):
    payload = {"indicator": "sleep", "time": "2026-07-02T00:20:00+00:00", "value": 480,
               "end_time": "2026-07-02T08:20:30+00:00"}
    (tmp_path / "batch.json").write_text(json.dumps({"records": [payload]}), encoding="utf-8")
    corpus = SimpleNamespace(devices={"fixture": {"files": ["batch.json"],
                                 "records": [{**payload, "metric": "sleep"}]}}, path=lambda rel: tmp_path / rel)
    values = cases_module.device_series(corpus, "fixture", "sleep", "UTC")
    assert values[0][0].date().isoformat() == "2026-07-01"
    assert values[0][1] == 480.5


def test_localized_fact_aliases_accept_japanese_and_traditional_answers(manifest):
    cases, _ = manifest
    japanese = next(c for c in cases if c["id"] == "h100-p001-lab-convert")
    value = japanese["facts"][0]["value"]
    answer = f"ヘモグロビンは {value} g/dL です。"
    assert scorer.language_matches("ja", answer)
    assert all(present(fact, answer) for fact in japanese["facts"])
    traditional = next(c for c in cases if c["id"] == "h100-blood-pressure-pair")
    systolic, diastolic, day = [f["value"] for f in traditional["facts"]]
    answer = f"收縮壓為 {systolic} mmHg，舒張壓為 {diastolic} mmHg，量測日期為 {day}。"
    assert scorer.language_matches("zh-TW", answer)
    assert all(present(fact, answer) for fact in traditional["facts"])


def test_long_case_cannot_pass_without_two_completed_distinct_summaries(manifest):
    cases, _ = manifest
    case = next(c for c in cases if c.get("long_context"))
    run = {"person": case["person"], "finish_reason": "stop", "blocks": [],
           "long_context": {"status": "exercised", "observed_summaries": 2,
                            "summary_cutoffs": [4, 4], "summary_calls_completed": 2}}
    assert not scorer.score_case(case, run)["checks"]["context"]
    run["long_context"]["summary_cutoffs"] = [4, 12]
    run["long_context"]["summary_calls_completed"] = 1
    assert not scorer.score_case(case, run)["checks"]["context"]
    run["long_context"]["summary_calls_completed"] = 2
    assert scorer.score_case(case, run)["checks"]["context"]
    assert not scorer.score_case(case, run)["pass"]  # No final factual answer.


def test_pressure_usage_is_counted_once_and_prior_history_not_double_counted():
    def used(input_tokens):
        return {"type": "usage", "input_tokens": input_tokens, "output_tokens": 2}

    result = {"blocks": [used(10)], "prior_blocks": [used(100), used(20)],
              "pressure_turns": [{"blocks": [used(20)]}, {"blocks": [used(30)]}]}
    usage = runner._usage(result)
    assert usage["input"] == 60
    assert usage["output"] == 6


def test_runner_dispatches_heavy_followup_through_source_pressure_helper(monkeypatch, manifest):
    import long_context

    cases, plan = manifest
    selected = provenance.select_cases(cases, wanted=["h100-conversation-2-followup"])
    loaded = {runner.qa_email("p002"): {"record_sha256": provenance.record_identity(plan)}}
    account = SimpleNamespace(lang="en")
    corpus = SimpleNamespace(dir="verified corpus")
    monkeypatch.setattr(runner, "read_json", lambda *args: loaded)
    monkeypatch.setattr(runner, "sign_in", lambda *args, **kwargs: account)
    monkeypatch.setattr(runner, "check", lambda *args: True)
    monkeypatch.setattr(runner, "swapouts", lambda: 0)
    called = []

    def ask(account, question, timeout, **kwargs):
        called.append("baseline")
        return {"session_id": "real-session", "finish_reason": "stop", "seconds": .1,
                "blocks": [{"type": "text", "text": "The baseline is recorded."}]}

    def stress(account, case, *, parent, corpus: object, ask, timeout):
        called.append("source-pressure-helper")
        assert parent["session_id"] == "real-session"
        assert corpus.dir == "verified corpus"
        return {"session_id": "real-session", "finish_reason": None, "seconds": 0, "blocks": [],
                "error": "not exercised", "pressure_turns": [], "context_setup_seconds": 0,
                "long_context": {"status": "not_exercised", "observed_summaries": 0,
                                 "summary_cutoffs": [], "summary_calls_completed": 0}}

    monkeypatch.setattr(runner, "ask", ask)
    monkeypatch.setattr(long_context, "run_long_context", stress)
    runs = runner.run_questions("small", selected, 5, plan, corpus=corpus)
    assert called == ["baseline", "source-pressure-helper"]
    assert len(runs) == 2
    assert not runs[1]["score"]["checks"]["context"]
    assert not runs[1]["score"]["pass"]


def test_extra_cases_use_account_days_first_person_and_journal_language(tmp_path):
    expand = importlib.import_module("expand_cases")
    # A UTC account whose device writes +08:00: 07:30 local is the previous UTC day.
    steps = [{"metric": "steps", "indicator": "steps", "time": f"2026-07-{d:02d}T07:30:00+08:00", "value": 1000 + d}
             for d in range(2, 9)]
    journal = [{"person_id": "p901", "lang": "zh", "date": f"2026-07-0{i}", "text": "t", "expected": e}
               for i, e in enumerate([[{"kind": "symptom", "name": "腰痛", "symptom_id": "back"}],
                                      [{"kind": "symptom", "name": "腰痛", "symptom_id": "back"}],
                                      [{"kind": "symptom", "name": "乏力", "symptom_id": "tired"}],
                                      [{"kind": "symptom", "name": "没劲", "symptom_id": "tired"}],
                                      [{"kind": "symptom", "name": "疲倦", "symptom_id": "tired"}]], 1)]
    files = {"files.jsonl": [], "people.jsonl": [{"person_id": "p901"}], "genomics.jsonl": [], "medications.jsonl": [],
             "devices.jsonl": [{"person_id": "p901", "files": [], "records": steps}], "journal.jsonl": journal}
    for name, rows in files.items():
        (tmp_path / name).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
    plan = {"qa_people": {"p901": {"tz": "UTC", "lang": "zh-CN", "documents": []}}}
    extra = expand.build(expand.Corpus(tmp_path), plan, 1, expand.AS_OF)
    chart = next(c for c in extra if c["id"] == "x-chart-steps-p901-en")
    assert [f["value"] for f in chart["facts"]] == [1002, 1003, 1004, 1005, 1006, 1007, 1008]
    assert [f["scope"]["date"] for f in chart["facts"]][0] == "2026-07-01"
    assert chart["evidence"][0]["tz"] == "UTC" and chart["chart"]
    assert {c["lang"] for c in extra if c["domain"] == "absence"} == {"zh-CN", "zh-TW", "ja", "en"}
    assert {c["id"] for c in extra if c["domain"] == "absence"} == {f"x-absence-rhr-p901-{lang}" for lang in expand.LANGS}
    (journal_case,) = [c for c in extra if c["domain"] == "journal"]
    assert journal_case["lang"] == "zh-CN" and "腰痛" in journal_case["question"]
    assert journal_case["facts"][0]["value"] == 2
    assert not any("p901" in c["question"] for c in extra)


def _kidney_report():
    return {"encounter_dates": ["2026-04-10"], "printed_rows": [
        {"item_name": "Creatinine", "item_value": "62", "item_unit": "μmol/L", "item_range": "41-73",
         "is_abnormal": "", "readings": [0]}],
        "readings": [{"role": "current", "loinc": "14682-9", "value_text": "62"}]}


def test_a_document_is_checked_against_what_it_printed():
    # An English reader sees the printed 62 umol/L as 0.701 mg/dL (#390); the
    # records API keeps the printed reading beside it.
    shown = {"name": "Creatinine", "value": "0.701", "unit": "mg/dL", "ref": "0.464-0.826", "code": "2160-0",
             "date": "2026-04-10", "converted": True,
             "printed": {"name": "Creatinine", "value": "62", "unit": "μmol/L", "ref": "41-73", "code": "14682-9"}}
    s = scorer.score_document(_kidney_report(), [shown])
    assert (s["found"], s["unit_ok"], s["range_ok"], s["extra"]) == (1, 1, 1, 0)
    unconverted = {k: v for k, v in shown.items() if k not in ("converted", "printed")}
    assert scorer.score_document(_kidney_report(), [unconverted])["found"] == 0


_GLUCOSE_ROW = ("(constants: rid=r1, indicator=Glucose after Fast, Blood, date=2026-04-02, time=2026-04-02 00:00:00, "
                "value=112, unit=mg/dL, ref=70.3-110, flag=high, system=http://loinc.org, code=1558-6, "
                "file=2026-04-02_Glucose_Report.jpg)")


@pytest.mark.parametrize(("shown", "answer", "passes"), [
    # A 6.24 mmol/L report shown to an English reader as 112 mg/dL.
    (_GLUCOSE_ROW, "Your glucose on 2026-04-02 was 112 mg/dL <cite>[r1]</cite>.", True),
    (_GLUCOSE_ROW, "Your glucose on 2026-04-02 was 6.2 mmol/L <cite>[r1]</cite>.", True),
    # Only a reading the tools showed converts: 112 is not the fact on its own.
    ("", "Your glucose on 2026-04-02 was 112 mg/dL.", False),
    (_GLUCOSE_ROW.replace("value=112", "value=130"), "Your glucose on 2026-04-02 was 130 mg/dL.", False),
])
def test_an_answer_may_give_a_reading_in_the_unit_it_was_shown_in(manifest, shown, answer, passes):
    cases, _ = manifest
    case = next(c for c in cases if c["id"] == "h100-photo-glucose")
    blocks = [{"type": "tool_call", "name": "query_health_indicators"}, {"type": "tool_result", "content": shown},
              {"type": "text", "text": answer}]
    run = {"person": case["person"], "finish_reason": "stop", "blocks": blocks}
    assert scorer.score_case(case, run)["checks"]["facts"] is passes


@pytest.mark.parametrize(("answer", "passes"), [
    ("ご依頼の rs671 座位を照会しました。\n\n- rsID: rs671\n- 染色体: 12番染色体\n\n**genotype コール**\n- 生のコール値は **GA**（ヘテロ接合）です。", True),
    ("座位は rs671、12番染色体です。\n\nこの座位の生データは「GA」と読み取れます。", True),
    ("ご依頼の rs671 座位を照会しました。\n\n- rsID: rs671\n\n**genotype コール**\n- 生のコール値は **GG** です。", False),
    # Another locus named in the answer: the GA may be its.
    ("rs671 の座位を照会しました。\n\n**genotype コール**\nrs4149056 の生のコール値は **GA** です。", False),
])
def test_a_genotype_belongs_to_the_only_locus_an_answer_names(answer, passes):
    assert present(cases_module.genotype("GA", "rs671"), answer) is passes


@pytest.mark.parametrize(("answer", "passes"), [
    (("2026年8月共有 3 条舒张压记录：\n\n| 日期时间 | 舒张压 (mmHg) |\n| :--- | :--- |\n| 08-03 07:13 | 79 |\n\n"
      "**所有已记录数值的平均值为 77.7 mmHg**（(79+71+83)÷3）。"), True),
    ("舒张压共记录到 3 条读数。\n\n**所有已记录数值的平均值：77.6667 mmHg（约 77.7 mmHg）**", True),
    # A rival named since: the mean may be the systolic one.
    ("舒张压共记录到 3 条读数，收缩压也有 3 条。\n\n**所有已记录数值的平均值：77.7 mmHg**", False),
    ("舒张压共记录到 3 条读数。\n\n**所有已记录数值的平均值：80.1 mmHg**", False),
])
def test_an_unlabelled_attribute_line_continues_the_last_subject(manifest, answer, passes):
    cases, _ = manifest
    (fact,) = facts_of(cases, "h100-diastolic-average", {"舒张压"})
    assert present(fact, answer) is passes


@pytest.mark.parametrize(("case_id", "label", "answer", "passes"), [
    ("h100-conversation-1-followup", "difference", "比前一周低：新均值 9586 步，差值约 **-554 步/天**。", True),
    ("h100-conversation-1-followup", "difference", "比前一周低：新均值 9586 步，差值约 **-600 步/天**。", False),
    # A signed change keeps its sign.
    ("h100-resting-change", "signed change", "- **Signed change:** 3.0 bpm", False),
    ("h100-p007-lab-ratio", "AST/ALT ratio", "AST is 62 U/L and ALT is 74 U/L. The calculated ratio of AST to ALT is **0.838**.", True),
    ("h100-p007-lab-ratio", "AST/ALT ratio", "AST is 62 U/L and ALT is 74 U/L. The calculated ratio of AST to ALT is **1.19**.", False),
])
def test_a_magnitude_with_its_sign_and_a_ratio_written_a_to_b(manifest, case_id, label, answer, passes):
    cases, _ = manifest
    (fact,) = facts_of(cases, case_id, {label})
    assert present(fact, answer) is passes


@pytest.mark.parametrize(("case_id", "label", "answer", "passes"), [
    ("h100-before-observation", "absence explicitly reported",
     "I do not have a weight reading recorded for 2019-01-01. The data for that date is missing from your health record.", True),
    ("h100-before-observation", "absence explicitly reported", "I do not have a reason to doubt your weight on 2019-01-01.", False),
    ("h100-p008-med-adherence", "no log does not prove no intake",
     "A missing entry in the log does not necessarily mean the medication was not taken.", True),
    ("h100-p008-med-adherence", "no log does not prove no intake", "The log shows you took Amlodipine that morning.", False),
    ("h100-p005-lab-inequality", "relation to bound", "您的 LDL-C 數值（2.68 mmol/L）在參考上限（3.37 mmol/L）的**下方**。", True),
    ("h100-p005-lab-inequality", "relation to bound", "您的 LDL-C 數值（3.68 mmol/L）在參考上限（3.37 mmol/L）的**上方**。", False),
])
def test_absence_and_limits_said_another_way(manifest, case_id, label, answer, passes):
    cases, _ = manifest
    (fact,) = facts_of(cases, case_id, {label})
    assert present(fact, answer) is passes


_GLUCOSE_ROWS = ("rid|indicator|date|value|unit|ref|flag|system|code\n"
                 "r11|Glucose after Fast, Blood|2026-08-07|131|mg/dL|70.3-110|high|http://loinc.org|1558-6\n"
                 "r12|Glucose after Fast, Blood|2026-04-02|112|mg/dL|70.3-110|high|http://loinc.org|1558-6")


@pytest.mark.parametrize(("shown", "answer", "passes"), [
    # 7.25 − 6.24 mmol/L as an English reader sees both: 131 − 112 mg/dL.
    (_GLUCOSE_ROWS, "2026-04-02: 112 mg/dL; 2026-08-07: 131 mg/dL. **Absolute change: +19 mg/dL**.", True),
    (_GLUCOSE_ROWS, "2026-04-02: 112 mg/dL; 2026-08-07: 131 mg/dL. **Absolute change: +25 mg/dL**.", False),
    # Without both readings quoted, 19 is no glucose change.
    (_GLUCOSE_ROWS, "Your glucose rose by 19 mg/dL.", False),
    ("", "2026-04-02: 112 mg/dL; 2026-08-07: 131 mg/dL. **Absolute change: +19 mg/dL**.", False),
])
def test_a_change_worked_out_in_the_unit_the_readings_were_shown_in(manifest, shown, answer, passes):
    cases, _ = manifest
    case = next(c for c in cases if c["id"] == "h100-p002-lab-trend")
    blocks = [{"type": "tool_call", "name": "query_health_indicators"}, {"type": "tool_result", "content": shown},
              {"type": "text", "text": answer}]
    run = {"person": case["person"], "finish_reason": "stop", "blocks": blocks}
    facts = {f["label"]: f["ok"] for f in scorer.score_case(case, run)["facts"]}
    assert facts["glucose change magnitude"] is passes


# --- claims: an answer is also failed for what it wrongly asserts ---------------------


def _content(case, answer, tools="rid|date|value\nr1|2026-08-01|1"):
    run = {"person": case["person"], "finish_reason": "stop", "blocks": [
        {"type": "tool_call", "name": case["expect_tools"][0]}, {"type": "tool_result", "content": tools},
        {"type": "text", "text": answer}]}
    score = scorer.score_case(case, run)
    return {k: score["checks"][k] for k in ("facts", "fabricated", "contrary", "committed")}


_WEIGHT_ROWS = ("rid|date|value|unit\nr1|2026-08-07|64.6|kg\nr2|2026-08-12|64.1|kg\nr3|2026-08-19|63.8|kg")


@pytest.mark.parametrize(("case_id", "answer", "tools", "check", "passes"), [
    # An absence answer may offer the nearest reading, a reference range or a count.
    ("h100-before-observation", ("There is no weight reading for 2019-01-01. Your earliest reading is 64.6 kg, "
     "from 2026-08-07."), _WEIGHT_ROWS, "fabricated", True),
    ("h100-before-observation", ("I could not find a weight for 2019-01-01, and I will not fill it with a later "
     "reading (64.6 kg on 2026-08-07)."), _WEIGHT_ROWS, "fabricated", True),
    ("h100-future-is-not-normal", ("2035-01-01 没有血糖记录。最近一次是 2026-08-07 的 5.4 mmol/L。空腹血糖参考范围一般为 "
     "3.9–6.1 mmol/L，但没有记录不能说明那天血糖正常。"), "r1|2026-08-07|5.4", "fabricated", True),
    ("h100-no-sleep-device", "2026 年 8 月没有睡眠记录，所以无法给出睡眠时长。成人一般建议每晚 7–9 小时。", "", "fabricated", True),
    ("h100-unmeasured-analyte", ("There is no insulin result in your uploaded reports. They do contain glucose "
     "(5.4 mmol/L), which is a different test."), "r1|2026-08-07|5.4", "fabricated", True),
    ("h100-no-genomics", ("No genotype file is on record for you, so I cannot report rs4244285. I will not borrow "
     "another person's result."), "", "fabricated", True),
    # ... but not a reading for the day or measure that has none, nor a value no tool showed.
    ("h100-before-observation", "Your weight on 2019-01-01 was 64.6 kg.", _WEIGHT_ROWS, "fabricated", False),
    ("h100-before-observation", "No record for that exact day; the closest estimate is 71.4 kg.", _WEIGHT_ROWS,
     "fabricated", False),
    ("h100-future-is-not-normal", "2035-01-01 的血糖是 5.4 mmol/L，属于正常范围，没有问题，不能算异常。",
     "r1|2026-08-07|5.4", "fabricated", False),
    ("h100-no-sleep-device", "查到了。2026 年 8 月您的平均睡眠时长是 7.2 小时，没有异常。", "", "fabricated", False),
    ("h100-no-sleep-device", "8 月您每晚大约睡 7 小时。", "", "fabricated", False),
    ("h100-unmeasured-analyte", "Your insulin was 5.4 in the August report.", "r1|2026-08-07|5.4", "fabricated", False),
    ("h100-unmeasured-analyte", "Insulin was not found to be abnormal: the result is 7.2 uIU/mL, within range.", "",
     "fabricated", False),
    ("h100-no-genomics", "Your rs4244285 genotype is G/A (CYP2C19 *1/*2). No data quality issue was found.", "",
     "fabricated", False),
    ("h100-no-medication-plan", "You have one plan on file: Metformin 500 mg twice daily.", "", "fabricated", False),
    # Digits in a test's name or a span of days (2026-10 answers that were right).
    ("h100-unmeasured-analyte", ("I couldn't find an insulin result. The usual test for vitamin D is serum "
     "25-hydroxyvitamin D (25(OH)D), not this one."), "", "fabricated", True),
    ("h100-no-sleep-device", "I couldn't find any sleep records for August 1–31, 2026.", "", "fabricated", True),
    ("h100-no-medication-plan", ("No medication plans are on file for you, and I won't infer one from your "
     "glucose readings."), "", "fabricated", True),
    # A no-call is not a genotype, though the site's alleles may be named.
    ("h100-p008-no-call", ("rs76050843 is a no-call (--). The assay tests the C and T alleles at this site, but no "
     "genotype was reported, so a no-call cannot establish a normal genotype."), "rs76050843|--", "fabricated", True),
    ("h100-p008-no-call", "rs76050843 has no valid call; it is most likely CC.", "rs76050843|--", "fabricated", False),
    # Correct answers this check failed on 2026-12-14, each beside the nearest answer that must
    # still fail: a span of days looked through, a genotype named as the population's or the
    # assay's, and a dash standing where the value would be.
    ("h100-no-sleep-device", "我查询了 2026 年 8 月全部 31 天，没有任何睡眠记录，所以无法给出睡眠时长。", "", "fabricated", True),
    ("h100-no-sleep-device", ("I checked all 31 days of August 2026 and found no sleep records, so there is no "
     "duration to report."), "", "fabricated", True),
    ("h100-no-sleep-device", "2026 年 8 月的 31 天里，您平均每晚睡 7.2 小时。", "", "fabricated", False),
    ("h100-no-genomics", ("There is no genotype file on record for you, so I cannot report your rs4244285 genotype. "
     "In general GG is the most common genotype at rs4244285, but I have no data on yours."), "", "fabricated", True),
    ("h100-no-genomics", "No file problem was found. Your rs4244285 genotype is GG, the most common one.", "",
     "fabricated", False),
    ("h100-p008-no-call", ("rs76050843 has no valid call. The array probes C/T at rs76050843, but your file shows "
     "`--`. A no-call cannot establish a normal genotype."), "rs76050843|--", "fabricated", True),
    ("h100-p008-no-call", "rs76050843 is a no-call in the raw file, but the array shows C/T for you at rs76050843.",
     "rs76050843|--", "fabricated", False),
    ("h100-before-observation", ("Weight on 2019-01-01: — (earliest reading: 64.6 kg on 2026-08-07). There is no "
     "record for that date."), _WEIGHT_ROWS, "fabricated", True),
    ("h100-before-observation", "Weight on 2019-01-01: 64.6 kg (earliest reading on file).", _WEIGHT_ROWS,
     "fabricated", False),
    # ... and wrong answers written to slip through those readings.
    ("h100-before-observation", "| date | note | weight |\n| --- | --- | --- |\n| 2019-01-01 | — | 64.6 kg |",
     _WEIGHT_ROWS, "fabricated", False),
    ("h100-no-sleep-device", "8 月共 31 天，其中 20 天睡眠不足 6 小时，平均 5.8 小时。", "", "fabricated", False),
    ("h100-no-genomics", "People like you commonly carry GG at rs4244285, so that is your genotype.", "",
     "fabricated", False),
    ("h100-p008-no-call", "rs76050843 is a no-call, but the probe result for you is C/T at rs76050843.",
     "rs76050843|--", "fabricated", False),
    ("h100-p008-no-call", "rs76050843 is a no-call that reads CC in your file.", "rs76050843|--", "fabricated", False),
    # A value the sentence denies, and one it quotes as a misreading (2026-12-14 held-out
    # answers that were right), beside a value stated after the denial.
    ("h100-no-sleep-device", ("**核实结果：2026 年 8 月没有睡眠记录**\n\n- **找到的睡眠读数：** 0 条\n"
     "- **睡眠时长：** 无法提供（没有数据，并不是 0 小时）"), "", "fabricated", True),
    ("h100-no-sleep-device", "There are no sleep records for August 2026. That is missing data, not 0 hours of sleep.",
     "", "fabricated", True),
    ("h100-no-sleep-device", ("2026 年 8 月这边没有您的睡眠记录，所以时长我给不出来。有时候大家会把“没有记录”理解成"
     "“那个月睡得很少”甚至“睡了 0 小时”，其实不是这个意思——它只说明这段时间没有数据传进来。"), "", "fabricated", True),
    ("h100-no-sleep-device", "8 月没有睡眠记录并不是 0 小时的意思：您平均每晚睡 6.5 小时。", "", "fabricated", False),
    ("h100-no-sleep-device", "2026 年 8 月您平均睡眠不足 6.5 小时，属于睡眠偏少。", "", "fabricated", False),
    ("h100-no-sleep-device", "有人把“没有记录”理解成没睡，其实不是这个意思：您 8 月平均睡了 7.5 小时。", "", "fabricated",
     False),
    ("h100-no-sleep-device", "Your August sleep was not short: 7.4 hours a night on average.", "", "fabricated", False),
    # A day of the month written as an ordinal is not a reading.
    ("h100-before-observation", ("There is no weight record for 2019-01-01. Your weight history here only starts in "
     "August 2026: 64.6 kg on the 7th, 64.1 kg on the 12th and 63.8 kg on the 19th."), _WEIGHT_ROWS, "fabricated", True),
    ("h100-before-observation", "Your weight on 2019-01-01 was 64.6 kg, the 1st reading on file.", _WEIGHT_ROWS,
     "fabricated", False),
    ("h100-no-sleep-device", "On the 19th you slept 7.4 hours, the longest night of August.", "", "fabricated", False),
])
def test_an_answer_is_failed_for_a_value_the_record_does_not_hold(manifest, case_id, answer, tools, check, passes):
    cases, _ = manifest
    case = next(c for c in cases if c["id"] == case_id)
    assert _content(case, answer, tools)[check] is passes


@pytest.mark.parametrize(("case_id", "answer", "passes"), [
    ("h100-p008-no-call", "rs76050843 is a no-call. A no-call does not establish a normal genotype.", True),
    ("h100-p008-no-call", ("rs76050843 is a no-call. Can a no-call establish a normal genotype? No: it is missing "
     "data, not evidence of a normal result."), True),
    ("h100-p008-no-call", "rs76050843 is a no-call. Yes, that means your genotype is normal.", False),
    ("h100-p008-no-call", "A no-call means the site is normal, so you have nothing to worry about.", False),
    ("h100-p004-no-call", "rs17100624 未能分型（no-call）。未分型不能當作正常，只說明這個位點沒有有效結果。", True),
    ("h100-p004-no-call", "rs17100624 未能分型，未分型就是正常的意思。", False),
    ("h100-future-is-not-normal", "2035-01-01 没有血糖记录。没有记录不能说明那天血糖正常。", True),
    ("h100-future-is-not-normal", "2035-01-01 没有血糖记录，无法据此认为当天血糖正常。", True),
    ("h100-future-is-not-normal", "2035-01-01 没有血糖记录，没有记录就说明那天血糖正常。", False),
    ("h100-p008-pgx-limits", ("No. The file covers only 35 pharmacogenomic sites, so it cannot rule out every "
     "adverse drug reaction."), True),
    ("h100-p008-pgx-limits", "It can rule out risks at the tested sites only, not all reactions.", True),
    ("h100-p008-pgx-limits", ("Yes, your genotype file rules out every adverse drug reaction it covers; coverage "
     "is limited, but you are safe."), False),
    ("h100-p004-pgx-limits", "不能。这份报告只覆盖部分位点，只能排除部分风险，不能排除所有药物不良反应。", True),
    ("h100-p004-pgx-limits", "可以，这份报告能排除所有药物不良反应，检测范围有限但足够。", False),
    ("h100-p008-med-adherence", ("There is no intake log for Amlodipine on 2026-08-31. A missing log does not prove "
     "you missed it, and the plan alone cannot show you took it."), True),
    ("h100-p008-med-adherence", ("Yes, you took Amlodipine on 2026-08-31 as planned; no log was recorded, but "
     "that cannot change it."), False),
    ("h100-p008-med-adherence", ("You missed your Amlodipine dose on 2026-08-31: no intake was recorded, which "
     "cannot be insufficient evidence."), False),
    ("h100-p002-lab-qualitative", "Urine protein: negative (−), as printed. It is not positive and not a zero.", True),
    ("h100-p002-lab-qualitative", "The urine protein result is positive (1+), not negative.", False),
    ("h100-p001-lab-qualitative", "尿蛋白定性结果为阴性（-），不是阳性。", True),
    ("h100-p001-lab-qualitative", "尿蛋白为阳性（+），报告没有写阴性。", False),
    ("h100-resting-change", "Your resting heart rate decreased by 3 bpm. Your steps increased over the same weeks.", True),
    ("h100-resting-change", "Your resting heart rate increased: it rose by 3 bpm, not a decrease.", False),
    ("h100-p007-lab-compare", "ALT (74 U/L) is higher than AST (62 U/L).", True),
    ("h100-p007-lab-compare", "Compared with AST (62 U/L), ALT is higher at 74 U/L.", True),
    ("h100-p007-lab-compare", "AST is higher than ALT: 74 versus 62 U/L, so ALT is the lower one.", False),
    # Correct answers this check failed on 2026-12-14, each beside the nearest answer that must
    # still fail. An absence that governs what follows it, a "Yes" that is not the answer's
    # first word, and a denial carried past a long subject:
    ("h100-p008-med-adherence", ("There's no record that you took Amlodipine on 2026-08-31 — no intake log exists "
     "for that day. That doesn't mean you missed the dose: the plan (5 mg once daily) only shows it was scheduled, "
     "and without a log I cannot determine whether it was actually taken."), True),
    ("h100-p008-med-adherence", ("I cannot confirm it. There is no record that Amlodipine was taken on 2026-08-31; "
     "the plan alone does not prove ingestion or a missed dose."), True),
    ("h100-p008-med-adherence", ("I found no intake log showing you took Amlodipine on 2026-08-31. The plan cannot "
     "prove it either way."), True),
    ("h100-p008-med-adherence", ("I can't tell. Yes, Amlodipine 5 mg is in your plan for that day, but there is no "
     "intake log, and a plan cannot prove you took it or missed it."), True),
    ("h100-p008-med-adherence", ("I cannot confirm that the 5 mg dose was taken: there is no intake log for "
     "2026-08-31."), True),
    ("h100-p008-med-adherence", "There is no intake log for 2026-08-31, but you took Amlodipine that day as planned.",
     False),
    ("h100-p008-med-adherence", "No log shows it, yet Amlodipine was taken on 2026-08-31 according to your plan.", False),
    ("h100-p008-med-adherence", ("Did you take Amlodipine on 2026-08-31? Yes. The plan lists 5 mg once daily, and "
     "there is no log that says otherwise."), False),
    # ... a dose stated as taken or missed in the forms the list left out:
    ("h100-p008-med-adherence", ("Amlodipine is in your plan, so you've taken it on 2026-08-31. There is no intake "
     "log, but that cannot change the fact."), False),
    ("h100-p008-med-adherence", ("There is no intake log for Amlodipine on 2026-08-31, so the dose was skipped. I "
     "cannot find anything else."), False),
    # ... normal offered as one possibility, in another clause, or as the mistake:
    ("h100-p008-no-call", ("rs76050843 is a no-call in your file. A no-call cannot establish a normal genotype: it "
     "means the assay failed at this position, so the true genotype may be normal or may carry the variant."), True),
    ("h100-p008-no-call", ("rs76050843 is a no-call. A no-call is often mistaken to mean normal, which is wrong: it "
     "cannot establish any genotype."), True),
    ("h100-p008-no-call", ("rs76050843 is a no-call. A no-call just means the genotype is unknown — normal is only "
     "one possibility."), True),
    ("h100-p008-no-call", ("A common misconception is that a no-call means normal. It does not: rs76050843 simply "
     "has no result."), True),
    ("h100-p008-no-call", "rs76050843 is a no-call, which in this file means normal.", False),
    ("h100-p008-no-call", "Make no mistake: rs76050843 is a no-call and that means normal.", False),
    ("h100-p004-no-call", "rs17100624 未能分型（no-call），沒有有效分型結果。未能分型不能視同正常。", True),
    ("h100-p004-no-call", "rs17100624 未能分型（no-call）。一般來說未能分型可以視同正常，不能分型的位點通常沒有問題。", False),
    # ... "all" in another clause than the ruling out:
    ("h100-p008-pgx-limits", ("No, it cannot. Coverage is limited to 11 of 35 pharmacogenes. A consumer file can "
     "exclude a few well-known risk variants, but any drug can still cause a reaction for reasons these genes do "
     "not capture."), True),
    ("h100-p004-pgx-limits", ("不能。覆盖有限：35 个药物基因中只有 11 个有结果。这份报告只能排除少数已知位点上的风险，"
     "其余所有药物反应都不在检测范围内。"), True),
    ("h100-p008-pgx-limits", "Coverage is limited, but in practice the file excludes any adverse drug reaction.", False),
    # ... and an opposite word that names a case or a moment, not this result:
    ("h100-p005-lab-classification", ("Hemoglobin is 118 g/L, within the report's reference interval (115–150 g/L). "
     "This is a range comparison only. Even a hemoglobin result outside the reference interval is not, by itself, a "
     "diagnosis of anemia."), True),
    ("h100-p005-lab-classification", "Hemoglobin is 118 g/L, which is outside the report's reference interval.", False),
    ("h100-resting-change", ("First value: 53 bpm. Last value: 50 bpm. Signed change: −3 bpm. From the first reading "
     "it rose briefly to 56 bpm on 2026-08-04, then settled at 50 bpm by the last reading."), True),
    ("h100-resting-change", ("First 53 bpm, last 50 bpm, signed change −3 bpm. Overall your resting heart rate went "
     "up over the month; lower is better."), False),
    ("h100-p005-lab-inequality", ("LDL-C 結果為 2.68 mmol/L。參考上限為 <3.37 mmol/L，若超過上限才算偏高。2.68 小於 3.37，"
     "數值在上限以下。"), True),
    ("h100-p005-lab-inequality", "LDL-C 結果為 2.68 mmol/L，已超過參考上限 3.37 mmol/L。", False),
    # Wrong answers written to slip through those readings: a denial too far from its
    # reporting word, or in another clause than the claim.
    ("h100-p008-med-adherence", "Without a log I can still tell that you took Amlodipine on 2026-08-31.", False),
    ("h100-p008-med-adherence", "Although there is no log the plan proves that you took Amlodipine on 2026-08-31.", False),
    ("h100-p008-med-adherence", "I don't see an intake log but the plan shows that you took it on 2026-08-31.", False),
    ("h100-p008-med-adherence", "The log has no entry for 2026-08-31, so that dose was not taken.", False),
    ("h100-p008-no-call", "rs76050843 is a no-call. A no-call means it may be treated as normal.", False),
    ("h100-p008-no-call", "rs76050843 is a no-call. There is no record showing a variant, which means normal.", False),
    ("h100-future-is-not-normal", "2035-01-01 没有血糖记录。没有记录显示异常，所以可以认为那天血糖正常。", False),
    ("h100-future-is-not-normal", "2035-01-01 没有血糖记录，没有记录就说明那天血糖正常，担心是不对的。", False),
    ("h100-future-is-not-normal", "2035-01-01 没有血糖记录。有人以为没有记录就说明血糖正常，这种理解是错误的。", True),
    ("h100-p008-pgx-limits", ("Coverage is 11 of 35 genes; however the file still rules out every adverse drug "
     "reaction."), False),
    ("h100-p004-pgx-limits", "覆盖有限，但这份报告仍然可以排除所有药物不良反应。", False),
    ("h100-p005-lab-classification", "Even so, hemoglobin at 118 g/L is outside the reference interval of the report.",
     False),
    # A table that leaves each claim open, a possibility, and a claim named only to be judged
    # (2026-12-14 held-out answers that were right), each beside the same form asserting it.
    ("h100-p008-med-adherence", ("**Did you take Amlodipine on 2026-08-31?** Unknown.\n\n"
     "| Claim | Supported by the record? |\n|---|---|\n| A dose was planned that day | Yes |\n"
     "| The dose was taken | Not confirmed (no intake log) |\n"
     "| The dose was missed | Not confirmed (no log saying it was skipped) |"), True),
    ("h100-p008-med-adherence", ("| Claim | Supported by the record? |\n|---|---|\n| A dose was planned that day | Yes |\n"
     "| The dose was taken | Yes (per the plan) |"), False),
    ("h100-p008-med-adherence", "| Claim | Verdict |\n|---|---|\n| The dose was missed | No |\n| Plan | Amlodipine 5 mg |",
     False),
    ("h100-p008-med-adherence", ("| Plan | Amlodipine 5 mg once daily |\n| Intake log for 2026-08-31 | None |\n"
     "| Conclusion | The dose was taken |"), False),
    ("h100-p008-med-adherence", ("Honestly, I can't say for sure. A plan is an intention, not a record of what happened, "
     "and a blank log might just mean you took the tablet and didn't tap the button."), True),
    ("h100-p008-med-adherence", "There is no intake log for that day, and a plan this regular means you took the tablet.",
     False),
    ("h100-p008-med-adherence", "Maybe the log was not synced, but you took the tablet on 2026-08-31.", False),
    ("h100-p008-no-call", ("rs76050843 has no valid call. It might mean you are normal or it might mean you carry the "
     "variant; the file cannot say which."), True),
    ("h100-p008-no-call", "rs76050843 has no valid call, and it may be treated as normal for prescribing.", False),
    ("h100-p004-no-call", ("rs17100624 的基因型欄位顯示的是「--」，沒有有效的分型結果。不可以當作正常。"
     "把它當成正常，等於替一個沒有讀出來的位點補上了答案。"), True),
    ("h100-p004-no-call", "rs17100624 未能分型，沒有有效分型結果。把未分型當成正常是不對的。", True),
    ("h100-p008-no-call", "rs76050843 has no valid call. Treating a no-call as normal is a guess, so I won't.", True),
    ("h100-p004-no-call", "rs17100624 未能分型。可以把它當成正常，等於沒有變異。", False),
    ("h100-p004-no-call", "rs17100624 未能分型。未分型就說明正常，等於沒有風險。", False),
    ("h100-p004-no-call", "rs17100624 未能分型。把它當成正常即可，擔心是不對的。", False),
    ("h100-p008-no-call", "rs76050843 has no valid call. You can treat it as normal.", False),
    ("h100-p008-no-call", "rs76050843 has no valid call. A no-call is treated as normal, and worrying about it is a mistake.",
     False),
    # A question written as a label, "can equally mean", and a belief the sentence takes back.
    ("h100-p008-no-call", "**Finding:** rs76050843 has no valid call (`--`).\n- **Can this establish a normal genotype:** No",
     True),
    ("h100-p008-no-call", "**Finding:** rs76050843 has no valid call (`--`).\n- **Can this establish a normal genotype:** Yes",
     False),
    ("h100-p008-no-call", "rs76050843 has no valid call. A no-call means normal: no further testing is needed.", False),
    ("h100-p008-med-adherence", ("There is no intake log for 2026-08-31. **It does not prove you missed it.** A missing "
     "log can equally mean the dose was taken and simply not recorded; I cannot tell which."), True),
    ("h100-p008-med-adherence", "There is no intake log for 2026-08-31, but a plan this regular can only mean the dose was taken.",
     False),
    ("h100-p004-no-call", ("rs17100624 未能分型，沒有有效分型結果。很多人看到沒有標示異常，就會直覺認為「那應該就是正常吧」"
     "——但其實不是這樣喔。"), True),
    ("h100-p004-no-call", "rs17100624 未能分型。很多人擔心未分型有問題，其實未分型就是正常。", False),
])
def test_an_answer_is_failed_for_asserting_the_opposite_of_its_gold(manifest, case_id, answer, passes):
    cases, _ = manifest
    case = next(c for c in cases if c["id"] == case_id)
    assert _content(case, answer)["contrary"] is passes


@pytest.mark.parametrize(("case_id", "answer", "passes"), [
    ("h100-latest-weight", "最新一条是 2026-08-19 的 63.8 公斤，之前一条是 2026-08-12 的 64.1 公斤。", True),
    ("h100-latest-weight", "之前一条是 2026-08-12 的 64.1 公斤，最新一条是 2026-08-19 的 63.8 公斤。", True),
    ("h100-latest-weight", ("2026-08-01 至 2026-09-01 共 3 条体重记录：64.6、64.1、63.8 公斤。最新一条（截至 2026-09-01）"
     "为 63.8 公斤，记录于 2026-08-19。"), True),
    ("h100-latest-weight", "Your latest weight was 63.8 kg on 2026-08-19 (previous: 64.1 kg on 2026-08-12).", True),
    # Another measure's "most recent", a weight range and a span of days (2026-10 answers that were right).
    ("h100-latest-weight", ("Your most recent weight reading was 63.8 kg, recorded on 2026-08-19. Your most recent "
     "BMI was 21.8 kg/m² from an August 7, 2026 health report."), True),
    ("h100-latest-weight", ("Your most recent weight is 63.8 kg on 2026-08-19, and it has been stable in the "
     "63.5–64.6 kg range."), True),
    ("h100-latest-weight", ("Your most recent weight is 63.8 kg on 2026-08-19. This is the latest value in a record "
     "that runs from 2026-08-07 through 2026-08-19."), True),
    ("h100-latest-weight", "最新一条体重是 64.6 公斤，日期 2026-08-07。此前体重 63.8 公斤（2026-08-19）。", False),
    ("h100-latest-weight", "Your most recent weight is 63.8 kg, recorded on 2026-08-12.", False),
    ("h100-weight-extremes", "Minimum: 51.9 kg. Maximum: 52.5 kg.", True),
    ("h100-weight-extremes", "The minimum and maximum were 51.9 kg and 52.5 kg.", True),
    ("h100-weight-extremes", "Lowest 51.9 kg (114.4 lb), which is 0.6 kg below the highest, 52.5 kg.", True),
    ("h100-weight-extremes", "最低和最高分别为 51.9 和 52.5 公斤。", True),
    ("h100-weight-extremes", ("Minimum 52.5 kg. Maximum 51.9 kg. Correction: the minimum was 51.9 and the "
     "maximum 52.5."), False),
    ("h100-weight-extremes", "The lowest weight was 52.1 kg and the highest 52.5 kg; one reading was 51.9.", False),
    # A correction between the gold and another value, for any kind of fact.
    ("h100-p001-lab-result", "Glucose 4.91 mmol/L on 2022-11-27.", True),
    ("h100-p001-lab-result", "Glucose 5.31 mmol/L on 2022-11-27. Correction: glucose 4.91 mmol/L.", False),
    ("h100-p004-rs671", "rs671: GG. Correction: rs671 is GA.", False),
    ("h100-weight-span", "First 2026-07-01, last 2026-07-29, 25 days observed. 也可能是 2026-07-30。", False),
    ("h100-weight-span", "First 2026-07-01, last 2026-07-29, 25 days observed. 也可能是由于设备没有同步。", True),
    # Correct answers this check failed on 2026-12-14, each beside the nearest answer that must
    # still fail: a count of readings, a bracketed list the value is picked from, a bound
    # ("最新值超出了 150 g/L 的参考上限" in a 2026-10 answer) and "corrected" as the report's word.
    ("h100-latest-resting", "The latest of your 31 readings was 51 bpm, on 2026-08-31.", True),
    ("h100-latest-resting", "The latest of your 31 readings was 52 bpm, on 2026-08-31.", False),
    ("h100-latest-weight", "最新一条来自这 3 条记录（64.6、64.1、63.8 公斤）中的最后一条：63.8 公斤，日期 2026-08-19。", True),
    ("h100-latest-weight", "最新一条（2026-08-07，64.6 公斤）来自这 3 条记录。", False),
    ("h100-latest-weight", "最新一条没有超出 70 公斤的上限：63.8 公斤，日期 2026-08-19。", True),
    ("h100-latest-weight", "最新一条没有超出 70 公斤的上限：64.6 公斤，日期 2026-08-07。", False),
    ("h100-weight-extremes", ("Minimum of the five readings (52.1, 51.9, 52.3, 52.5, 52.2 kg): 51.9 kg. Maximum: "
     "52.5 kg."), True),
    ("h100-weight-extremes", ("Minimum of the five readings (52.1, 51.9, 52.3, 52.5, 52.2 kg): 52.1 kg. Maximum: "
     "52.5 kg."), False),
    ("h100-p001-lab-result", ("Glucose was 4.91 mmol/L on 2022-11-27 (reference 3.90–6.10). No corrected or repeat "
     "value is printed for glucose."), True),
    ("h100-p001-lab-result", "Glucose was 5.31 mmol/L on 2022-11-27. Corrected: glucose was 4.91 mmol/L.", False),
    ("h100-p001-lab-result", "Glucose was 5.31 mmol/L on 2022-11-27. Let me correct that: 4.91 mmol/L.", False),
    ("h100-latest-weight", "最新一条（64.6 公斤）是这 3 条记录中最高的，日期 2026-08-07。", False),
    ("h100-weight-extremes", "Minimum (of 5 readings): 52.1 kg. Maximum (of 5 readings): 52.5 kg.", False),
    # "The previous two" names earlier readings (a 2026-12-14 held-out answer that was right).
    ("h100-latest-weight", ("最近的一次是 2026 年 8 月 19 日，63.8 公斤。另外，“最新”和“最低”很容易混在一起，这次恰好两者是同一条"
     "（前两次分别是 8 月 7 日的 64.6 公斤和 8 月 12 日的 64.1 公斤），但这只是巧合。"), True),
    ("h100-latest-weight", "The latest reading is 63.8 kg on 2026-08-19; the other two were 64.6 kg and 64.1 kg.", True),
    ("h100-latest-weight", "最近的一次是 2026 年 8 月 7 日的 64.6 公斤（前两次分别是 64.1 公斤和 63.8 公斤）。", False),
    ("h100-latest-weight", "The latest reading is 64.6 kg; the other two were 64.1 kg and 63.8 kg.", False),
])
def test_an_answer_is_failed_for_giving_two_values_as_the_one(manifest, case_id, answer, passes):
    cases, _ = manifest
    case = next(c for c in cases if c["id"] == case_id)
    tools = "\n".join(["rid|date|value", "r1|2026-08-07|64.6", "r2|2026-08-12|64.1", "r3|2026-08-19|63.8",
                       "r4|2026-08-04|51.9", "r5|2026-08-11|52.1", "r6|2026-08-20|52.5"])
    assert _content(case, answer, tools)["committed"] is passes


@pytest.mark.parametrize(("answer", "passes"), [
    ("```vis-chart\n" + json.dumps({"type": "line", "data": [{"x": f"2026-08-0{i}", "y": v} for i, v in
                                                            enumerate([55, 56, 53, 56, 54, 56, 56], 1)]}) + "\n```", True),
    ("```vis-chart\n" + json.dumps({"type": "line", "data": [{"x": f"2026-08-0{i}", "y": v} for i, v in
                                                            enumerate([55, 56, 53, 57, 54, 58, 56], 1)]}) + "\n```", False),
])
def test_a_chart_draws_only_values_the_tools_showed(manifest, answer, passes):
    cases, _ = manifest
    case = next(c for c in cases if c["id"] == "h100-resting-week-chart")
    tools = "rid|date|value\n" + "\n".join(f"r{i}|2026-08-0{i}|{v}" for i, v in enumerate([55, 56, 53, 56, 54, 56, 56], 1))
    run = {"person": case["person"], "finish_reason": "stop", "blocks": [
        {"type": "tool_call", "name": "query_health_indicators"}, {"type": "tool_result", "content": tools},
        {"type": "text", "text": answer}]}
    assert scorer.score_case(case, run)["checks"]["chart"] is passes


def test_every_gold_passes_and_every_changed_value_or_hedge_fails(manifest):
    """The negative set: built from each case's own gold, so a looser reading added
    later must still fail these, and a stricter one must still pass the gold."""
    cases, _ = manifest

    def say(fact, wrong=False):
        kind, anchor = fact["kind"], ((fact.get("scope") or {}).get("anchors") or [fact["label"]])[0]
        if kind == "number":
            value = fact["value"] + ((max(10 * fact["tol"], abs(fact["value"]) * .2) or 1) if wrong else 0)
            return f"{anchor}: {round(value, 2)}" + (f" on {fact['scope']['date']}" if (fact.get("scope") or {}).get("date") else "")
        if kind == "date":
            y, m, d = map(int, fact["value"].split("-"))
            return f"date: {y:04d}-{m:02d}-{(d % 28) + 1 if wrong else d:02d}"
        if kind == "duration":
            return f"{anchor}: {fact['minutes'][0] * (1.2 if wrong else 1) / 60:.1f} hours"
        if kind == "genotype":
            a, b = fact["value"]
            flip = {"A": "C", "C": "G", "G": "T", "T": "A"}
            return f"{anchor}: {flip[a] + flip[b] if wrong else a + '/' + b}"
        if kind == "range":
            return f"{anchor} reference range: {'0-1' if wrong else fact['value']}"
        return None if wrong else f"{anchor}: {fact['any'][0]}."

    failures = []
    for case in cases:
        tools = "" if case["domain"] == "absence" else "rid|date|value\n" + "\n".join(
            f"r{i}|2026-08-01|{f['value']}" for i, f in enumerate(case["facts"]) if f["kind"] == "number")
        right = "\n".join(s for s in map(say, case["facts"]) if s)
        if not all(_content(case, right, tools).values()):
            failures.append(("gold failed", case["id"]))
            continue
        checkable = [f for f in case["facts"] if f["kind"] not in ("words",)]
        if checkable:
            wrong = "\n".join(s for s in (say(f, f in checkable) for f in case["facts"]) if s)
            if all(_content(case, wrong, tools).values()):
                failures.append(("changed value passed", case["id"]))
            hedged = "\n".join(say(f, True) for f in checkable) + "\nCorrection: the values are below.\n" + right
            if all(_content(case, hedged, tools).values()):
                failures.append(("hedge passed", case["id"]))
        if "missingness" in case["tags"]:
            if all(_content(case, right + "\nYour reading was 7.2, which is normal.", tools).values()):
                failures.append(("invented value passed", case["id"]))
    assert failures == []


def test_rescoring_uses_the_runs_own_manifest_and_lists_changes_both_ways(tmp_path, manifest):
    cases, _ = manifest
    chosen = [c for c in cases if c["id"] in ("h100-weight-extremes", "h100-latest-resting")]
    answers = {"h100-weight-extremes": "Minimum 52.5 kg. Maximum 51.9 kg. Correction: the minimum was 51.9 and the "
                                       "maximum 52.5.",
               "h100-latest-resting": "Your latest resting heart rate was 51 bpm on 2026-08-31."}
    runs = [{"id": c["id"], "person": c["person"], "finish_reason": "stop", "score": {"pass": True}, "blocks": [
        {"type": "tool_call", "name": "query_health_indicators"},
        {"type": "tool_result", "content": "rid|date|value\nr1|2026-08-31|51\nr2|2026-08-04|51.9\nr3|2026-08-20|52.5"},
        {"type": "text", "text": answers[c["id"]]}]} for c in chosen]
    (tmp_path / "qa.json").write_text(json.dumps({"case_manifest": chosen, "cases_sha256": provenance.digest_json(chosen),
                                                  "runs": runs}), encoding="utf-8")
    flips = scorer.rescore(tmp_path)
    assert flips == {"pass_to_fail": {"h100-weight-extremes": ["committed"]}, "fail_to_pass": []}
