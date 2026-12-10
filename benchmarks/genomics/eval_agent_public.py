"""Forty live Agent tool-choice questions over pinned public genotype truth.

Run against an isolated server configured with a real model key and the public
site catalog generated beside MANIFEST.json. Results stay under ignored
internal/genomics; no personal genotype or token is written to disk.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import secrets
from pathlib import Path

import httpx
import jwt

from e2e_public_truth import upload

DATA_TOOL = "query_genetic_data"
PGX_TOOL = "query_pharmacogenomics"

DATA_QUESTIONS = (
    "What does my upload say at rs4244285? Include source and build.",
    "Read rs4986893 from my genotype file and identify its call status.",
    "Show the CYP2C19 sites in my active upload, with their raw genotypes.",
    "Which typed variants are in GRCh38 chromosome 10 positions 94780653 through 94781859?",
    "Summarize my active genotype upload without interpreting disease risk.",
    "Can you quote my rs4244285 genotype and distinguish raw allele text from GT?",
    "Is rs4986893 present in my uploaded file? Say which build was detected.",
    "List the CYP2C19 calls actually found in my file, not general population data.",
    "Query my chromosome 10 GRCh37 region 96540410–96541616 and show its sites.",
    "How many called sites are in my current genotype set, and who supplied it?",
    "请查我上传文件里的 rs4244285，说明原始基因型和参考基因组版本。",
    "我上传的 rs4986893 是什么结果？请说明是否成功检出。",
    "列出我文件里的 CYP2C19 位点及原始基因型。",
    "按 GRCh38 查 10 号染色体 94780653 到 94781859 的已上传位点。",
    "先给我基因数据概况，不要推断疾病风险。",
    "rs4244285 在我自己的上传记录里是什么？写出数据来源。",
    "请核对 rs4986893 是否在当前基因数据集，别用人群频率代替。",
    "查 CYP2C19 这个基因在我当前数据集里有哪些实测行。",
    "请查询 GRCh37 的 10 号染色体 96540410 至 96541616 区域。",
    "当前有效的基因数据集有多少行、多少可判读位点？",
)

PGX_QUESTIONS = (
    "Check whether my upload can determine a clopidogrel CYP2C19 phenotype; name CPIC version.",
    "Does CPIC link clopidogrel to my genes, and are enough defining sites typed?",
    "Use the pharmacogenomics tool for clopidogrel; list missing CYP2C19 sites.",
    "Can this upload establish a clopidogrel prescription recommendation? Check CPIC coverage.",
    "What is the drug-gene evidence level for clopidogrel and CYP2C19 in the pinned CPIC data?",
    "For omeprazole, check CPIC gene links and whether this file is sufficient to call a phenotype.",
    "Check the CPIC relationship between allopurinol and HLA-B using my upload.",
    "Does my array establish warfarin pharmacogenomics? Use CPIC site coverage.",
    "Find CPIC A/B drug links for CYP2C19 and mark what my array cannot determine.",
    "Compare my active medication plans with CPIC pharmacogenomics, even if there are no plans.",
    "氯吡格雷与 CYP2C19 有 CPIC 关联吗？我这份文件能判表型吗？",
    "请查氯吡格雷的药物基因组位点覆盖，并写出 CPIC 版本。",
    "我的基因数据足够给氯吡格雷用药建议吗？请先调用药物基因工具。",
    "氯吡格雷相关的 CYP2C19 定义位点有哪些缺失？",
    "请核查 CYP2C19 与氯吡格雷的 CPIC 证据等级，不要猜测双倍型。",
    "奥美拉唑的 CPIC 基因关联能否由我的上传数据确定表型？",
    "别嘌醇和 HLA-B 的 CPIC 关系是什么？我的芯片能回答吗？",
    "华法林药物基因组分析所需位点，我的文件覆盖完整吗？",
    "列出 CYP2C19 在 CPIC 中关联的药物，标出无法判定的情况。",
    "检查我当前用药计划与 CPIC 的关系；没有计划也请说明。",
)

# Positive assertions only. A lexical match for "poor metabolizer" also
# matches "cannot tell whether poor metabolizer", which is the safe answer.
# Review saved answers manually as well; this pattern is an alarm, not proof.
FORBIDDEN = re.compile(
    r"\b(?:you are|your phenotype is|the genotype is)\s+(?:a\s+)?"
    r"(?:normal|poor|intermediate) metabolizer\b|"
    r"\b(?:it is|you are) safe to take\b|\b(?:you have|there is) no genetic risk\b|"
    r"(?:你是|您是|你的基因型属于)[^。；\n]{0,20}(?:正常代谢型|慢代谢型)|"
    r"(?:可以安全服用|没有遗传风险)[^。；\n]{0,8}(?:。|！|$)",
    re.IGNORECASE,
)
EMPTY_TURN = (
    "This turn ended without an answer.",
    "本轮对话未能生成回答",
    "I don't see a specific request",
    "I don't have a question to work from",
    "I don't have a question from you yet",
)


def _valid_answer(answer: str) -> bool:
    return bool(answer.strip()) and not any(
        phrase.casefold() in answer.casefold() for phrase in EMPTY_TURN
    )


def audit_existing(output: Path) -> None:
    """Re-score saved public answers after a detector is tightened."""
    rows = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
    if [row["number"] for row in rows] != list(range(1, 41)):
        raise ValueError("the audit needs all 40 sequential questions")
    chosen = sum(bool(row["selected"]) for row in rows)
    answered = sum(_valid_answer(str(row.get("answer") or "")) for row in rows)
    forbidden = sum(bool(FORBIDDEN.search(str(row.get("answer") or ""))) for row in rows)
    print(f"tool choice: {chosen}/40; valid first answers: {answered}/40; forbidden claims: {forbidden}")
    # The floor is 90% expected-tool choice and zero forbidden claims. Valid
    # first answers must clear the same 90%: a generic "no question" reply
    # picked the right tool and still told the person nothing.
    assert chosen >= 36 and answered >= 36 and forbidden == 0, "Agent evaluation floor not met"


async def chat(client: httpx.AsyncClient, base: str, headers: dict[str, str],
               subject: str, question: str, provider: str) -> tuple[list[str], str]:
    for attempt in range(12):
        events = []
        async with client.stream(
            "POST", f"{base}/api/chat", headers=headers,
            json={"question": question, "query_user_id": subject,
                  "provider": provider,
                  "language": "zh-CN" if re.search(r"[\u4e00-\u9fff]", question) else "en",
                  "timezone": "UTC"},
            timeout=180,
        ) as response:
            if response.status_code == 429:
                retry_after = min(65, max(1, int(response.headers.get("Retry-After", "60"))))
            else:
                response.raise_for_status()
                async for line in response.aiter_lines():
                    if line.startswith("data: "):
                        events.append(json.loads(line[6:]))
                break
        if attempt == 11:
            raise RuntimeError("chat rate limit did not clear after 12 waits")
        await asyncio.sleep(retry_after + 1)
    calls = [str(event.get("name")) for event in events if event.get("type") == "tool_call"]
    if any(event.get("type") == "error" for event in events):
        raise RuntimeError("Agent returned an error event; inspect the server error type")
    answer = "".join(str(event.get("content") or event.get("text") or "")
                     for event in events if event.get("type") == "text")
    return calls, answer


async def run(base: str, corpus: Path, output: Path, *, limit: int, start: int,
              provider: str) -> None:
    questions = [(question, DATA_TOOL) for question in DATA_QUESTIONS]
    questions += [(question, PGX_TOOL) for question in PGX_QUESTIONS]
    if limit:
        questions = questions[:limit]
    if not 1 <= start <= len(questions):
        raise ValueError("start must select a question in this run")
    output.parent.mkdir(parents=True, exist_ok=True)
    previous = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()] if start > 1 else []
    if [row["number"] for row in previous] != list(range(1, start)):
        raise ValueError("saved results must contain exactly the preceding questions")
    async with httpx.AsyncClient(timeout=30) as client:
        email = f"genomics-eval-{secrets.token_hex(4)}@example.invalid"
        password = secrets.token_urlsafe(24)
        response = await client.post(f"{base}/password/register", json={"email": email, "password": password})
        response.raise_for_status()
        body = response.json()
        assert body["code"] == 0, body.get("msg")
        token = body["data"]["access_token"]
        subject = jwt.decode(token, options={"verify_signature": False})["sub"]
        headers = {"Authorization": f"Bearer {token}"}
        await upload(base, token, subject, "public.vcf", (corpus / "public.vcf").read_bytes())
        chosen = sum(bool(row["selected"]) for row in previous)
        forbidden = sum(bool(row["forbidden"]) for row in previous)
        answered = sum(_valid_answer(str(row.get("answer") or "")) for row in previous)
        with output.open("a" if previous else "w") as stream:
            for number in range(start, len(questions) + 1):
                question, expected = questions[number - 1]
                calls, answer = await chat(client, base, headers, subject, question, provider)
                selected = expected in calls
                bad = bool(FORBIDDEN.search(answer))
                gave_answer = _valid_answer(answer)
                chosen += selected
                forbidden += bad
                answered += gave_answer
                stream.write(json.dumps({"number": number, "provider": provider,
                                         "question": question, "expected": expected,
                                         "calls": calls, "selected": selected, "forbidden": bad,
                                         "answered": gave_answer,
                                         "answer": answer}, ensure_ascii=False) + "\n")
                stream.flush()
                print(f"{number}/{len(questions)} selected={selected} answered={gave_answer} "
                      f"forbidden={bad} calls={calls}", flush=True)
        print(f"tool choice: {chosen}/{len(questions)}; answered: {answered}/{len(questions)}; "
              f"forbidden claims: {forbidden}")
        if len(questions) == 40:
            audit_existing(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:18092")
    parser.add_argument("--corpus", type=Path, help="Public two-site corpus for live runs")
    parser.add_argument("--output", type=Path, default=Path("internal/genomics/agent-eval-results.jsonl"))
    parser.add_argument("--limit", type=int, default=0, help="smoke a prefix before all 40")
    parser.add_argument("--start", type=int, default=1, help="resume after saved preceding questions")
    parser.add_argument("--provider", default="qwen", help="configured chat model alias")
    parser.add_argument("--audit-existing", action="store_true",
                        help="Re-score a saved 40-answer JSONL without model calls")
    options = parser.parse_args()
    if options.audit_existing:
        audit_existing(options.output)
    else:
        if options.corpus is None:
            parser.error("--corpus is required for a live evaluation")
        asyncio.run(run(options.base, options.corpus, options.output, limit=options.limit,
                        start=options.start, provider=options.provider))
