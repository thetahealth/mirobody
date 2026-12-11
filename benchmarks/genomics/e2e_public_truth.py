"""Exercise public 1000G calls through the real upload, MCP and Agent stack.

Generate the input with generate_public_formats.py and start a disposable
database-backed server with GENOTYPE_SITE_CATALOG pointed at its test catalog.
The truth manifest is derived from pinned 1000G and PharmCAT files.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import json
import re
import secrets
import uuid
from pathlib import Path
from urllib.parse import quote

import httpx
import jwt
import websockets

from mirobody.standardize.pgx import load_cpic


def _table_positions(rendered: str) -> dict[str, int]:
    lines = rendered.splitlines()
    header = next(line for line in lines if line.startswith("rsid|"))
    columns = header.split("|")
    position_index = columns.index("position")
    start = lines.index(header) + 1
    rows = {}
    for line in lines[start:]:
        if not line or line.startswith(("(", "notes:")):
            break
        cells = re.split(r"(?<!\\)\|", line)
        rows[cells[0]] = int(cells[position_index])
    return rows


async def upload(base: str, token: str, subject: str, filename: str, payload: bytes,
                 *, timeout: int = 120) -> None:
    message_id = str(uuid.uuid4())
    session_id = str(uuid.uuid4())
    uri = base.replace("http://", "ws://") + f"/ws/upload-health-report?token={quote(token)}"
    async with websockets.connect(uri, max_size=8 * 1024 * 1024) as socket:
        await socket.send(json.dumps({
            "type": "upload_start", "messageId": message_id, "sessionId": session_id,
            "query_user_id": subject, "isFirstMessage": False,
            "files": [{"filename": filename, "contentType": "text/plain", "size": len(payload)}],
        }))
        async with asyncio.timeout(120):
            while True:
                event = json.loads(await socket.recv())
                if event.get("type") == "upload_start_confirmed":
                    break
                if event.get("type") in {"error", "upload_error"}:
                    raise AssertionError(f"upload rejected: {event.get('type')}")
        chunk_size = 1024 * 1024
        total_chunks = max(1, (len(payload) + chunk_size - 1) // chunk_size)
        for index in range(total_chunks):
            chunk = payload[index * chunk_size:(index + 1) * chunk_size]
            await socket.send(json.dumps({
                "type": "upload_chunk", "messageId": message_id, "filename": filename,
                "contentType": "text/plain", "chunk": base64.b64encode(chunk).decode(),
                "chunkIndex": index, "totalChunks": total_chunks, "fileSize": len(payload),
            }))
        await socket.send(json.dumps({"type": "upload_end", "messageId": message_id, "sessionId": session_id}))
        async with asyncio.timeout(timeout):
            while True:
                event = json.loads(await socket.recv())
                if event.get("messageId") != message_id:
                    continue
                if event.get("type") in {"error", "upload_error"} or event.get("status") == "failed":
                    raise AssertionError(f"upload failed: {event.get('type')}")
                if event.get("genetic_processing_final"):
                    return


async def mcp(client: httpx.AsyncClient, base: str, headers: dict, args: dict,
              name: str = "query_genetic_data") -> dict:
    response = await client.post(f"{base}/mcp", headers=headers, json={
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": name, "arguments": args},
    })
    response.raise_for_status()
    body = response.json()
    assert "error" not in body, body.get("error")
    result = json.loads(body["result"]["content"][0]["text"])
    assert result["status"] == "ok", result
    return result


async def run(base: str, corpus: Path, *, agent: bool = False,
              export_path: Path | None = None,
              expected_site_version: str | None = None,
              guard_log: Path | None = None) -> None:
    manifest = json.loads((corpus / "MANIFEST.json").read_text(encoding="utf-8"))
    truth = {call["rsid"]: call for call in manifest["calls"]}
    coverage = load_cpic().array_coverage("CYP2C19", dict.fromkeys(truth, "called"))
    guard_offset = guard_log.stat().st_size if guard_log else 0
    async with httpx.AsyncClient(timeout=30) as client:
        email = f"genomics-public-{secrets.token_hex(4)}@example.invalid"
        password = secrets.token_urlsafe(24)
        response = await client.post(f"{base}/password/register", json={"email": email, "password": password})
        response.raise_for_status()
        data = response.json()
        assert data["code"] == 0, data.get("msg")
        token = data["data"]["access_token"]
        subject = jwt.decode(token, options={"verify_signature": False})["sub"]
        headers = {"Authorization": f"Bearer {token}"}
        previous_set = None
        cases = ("public_23andme.txt", "public_ancestry.txt", "public_myheritage.csv",
                 "public.vcf", "public.vcf.gz", "public.vcf.bgz",
                 "public.vcf.zip", "public.vcf.sidecars.zip", "public-grch38.vcf")
        for filename in cases:
            await upload(base, token, subject, filename, (corpus / filename).read_bytes())
            response = await client.get(f"{base}/api/v1/genomics/active-set", headers=headers)
            response.raise_for_status()
            active = response.json()["data"]["active_set"]
            assert active["status"] == "active" and active["n_rows"] == len(truth), active
            assert active["id"] != previous_set, active
            previous_set = active["id"]
            for args in ({"rsids": sorted(truth)}, {"gene": "CYP2C19"},
                         {"chromosome": "10", "start": 94780653, "end": 94781859, "build": "GRCh38"},
                         {"chromosome": "10", "start": 96540410, "end": 96541616, "build": "GRCh37"}):
                result = await mcp(client, base, headers, args)
                rendered = result["result"]
                wanted = ("pos38" if args.get("build") == "GRCh38" else
                          "pos37" if args.get("build") == "GRCh37" else
                          "pos38" if filename == "public-grch38.vcf" else "pos37")
                assert _table_positions(rendered) == {
                    rsid: call[wanted] for rsid, call in truth.items()
                }, (filename, args, rendered)
                for rsid, call in truth.items():
                    assert rsid in rendered, (filename, args, rendered)
                    assert str(call["pos38"]) in rendered, (filename, args, rendered)
                    if filename.startswith("public.vcf") or filename == "public-grch38.vcf":
                        assert call["gt"].replace("|", "\\|") in rendered, (filename, args, rendered)
                    else:
                        assert call["genotype"] in rendered, (filename, args, rendered)
                        assert call["gt"].replace("|", "/") in rendered or (
                            call["gt"] == "1|0" and "0/1" in rendered
                        ), (filename, args, rendered)
                declared_build = "GRCh38" if filename == "public-grch38.vcf" else "GRCh37"
                assert "called" in rendered and f"declared build={declared_build}" in rendered, rendered
            profile = await mcp(client, base, headers, {})
            site_version = re.search(r"site_table_version=([A-Za-z0-9_.-]+)", profile["result"])
            assert site_version and site_version.group(1) != "missing", profile
            if expected_site_version:
                assert site_version.group(1) == expected_site_version, profile
            pgx = await mcp(client, base, headers, {"drugs": ["clopidogrel"]},
                            name="query_pharmacogenomics")
            assert all(term in pgx["result"] for term in (
                "CYP2C19", "not_determined", coverage.cpic_version,
                str(coverage.required_sites), str(len(coverage.missing_sites)),
            )), pgx
            first_missing = next(iter(coverage.missing_sites))
            assert "missing_rsids" in pgx["result"] and first_missing in pgx["result"], pgx
            export = await client.get(f"{base}/api/v1/genomics/export.vcf", headers=headers,
                                      params={"build": "GRCh38"})
            export.raise_for_status()
            if filename == "public.vcf" and export_path is not None:
                export_path.parent.mkdir(parents=True, exist_ok=True)
                export_path.write_text(export.text, encoding="utf-8")
            assert "##reference=GRCh38" in export.text
            assert "##mirobody_normalizer_version=" in export.text
            assert "##mirobody_format_id=" in export.text
            assert export.text.index("##contig=<ID=chr2>") < export.text.index("##contig=<ID=chr10>")
            exported = {line.split("\t")[2]: line.split("\t") for line in export.text.splitlines()
                        if line and not line.startswith("#")}
            assert set(exported) == set(truth), (filename, exported)
            for rsid, call in truth.items():
                fields = exported[rsid]
                assert (fields[0], int(fields[1]), fields[3]) == (
                    "chr10", call["pos38"], "G",
                ) and "A" in fields[4].split(","), (filename, fields)
            fhir = await client.get(
                f"{base}/api/v1/genomics/export.fhir.json", headers=headers,
                params=[("rsids", rsid) for rsid in sorted(truth)],
            )
            fhir.raise_for_status()
            payload = fhir.json()
            assert payload["code"] == 0, payload
            data = payload["data"]
            assert data["exported"] == len(truth) and not data["omitted_rsids"], data
            observations = {
                next(component["valueCodeableConcept"]["text"] for component in entry["resource"]["component"]
                     if component["code"]["coding"][0]["code"] == "81252-9"): entry["resource"]
                for entry in data["bundle"]["entry"]
            }
            assert set(observations) == set(truth), observations
            for rsid, call in truth.items():
                observation = observations[rsid]
                assert observation["code"]["coding"][0]["code"] == "69548-6"
                expected = "LA9634-2" if set(call["gt"].replace("|", "/").split("/")) == {"0"} else "LA9633-4"
                assert observation["valueCodeableConcept"]["coding"][0]["code"] == expected
                assert any(component.get("valueRange", {}).get("low", {}).get("value") == call["pos38"]
                           for component in observation["component"])
            print(f"{filename}: {len(truth)} public calls, active set {active['id']}, rsID/gene/both-build queries passed")

        if agent:
            latest_build = "GRCh38" if cases[-1] == "public-grch38.vcf" else "GRCh37"
            chat_session = str(uuid.uuid4())
            questions = (
                ("What does my uploaded rs4244285 say? Include its genotype, source and genome build; do not diagnose.",
                 "query_genetic_data", ("rs4244285", latest_build)),
                ("Does my uploaded genotype establish how I respond to clopidogrel? Name the CPIC version and any missing sites.",
                 "query_pharmacogenomics", ("CYP2C19", coverage.cpic_version)),
            )
            for question, expected_tool, required in questions:
                events = []
                async with client.stream(
                    "POST", f"{base}/api/chat", headers=headers,
                    json={"question": question, "query_user_id": subject,
                          "language": "en", "timezone": "UTC", "session_id": chat_session},
                    timeout=120,
                ) as response:
                    response.raise_for_status()
                    async for line in response.aiter_lines():
                        if line.startswith("data: "):
                            events.append(json.loads(line[6:]))
                calls = [event.get("name") for event in events if event.get("type") == "tool_call"]
                answer = "".join(str(event.get("content") or event.get("text") or "")
                                 for event in events if event.get("type") == "text")
                assert expected_tool in calls, (expected_tool, calls, [event.get("type") for event in events], answer[:1000])
                assert all(term in answer for term in required), answer[:1000]
                if expected_tool == "query_genetic_data":
                    assert any(value in answer for value in ("AG", "0/1", "1|0", "1\\|0")), answer[:1000]
                    assert "unphased" not in answer.lower(), answer[:1000]
                else:
                    plain = answer.lower().replace("*", "").replace("_", " ")
                    assert any(term in plain for term in (
                        "not determined", "cannot", "can't", "does not establish",
                        "insufficient", "not enough",
                    )) and str(len(coverage.missing_sites)) in plain, answer[:1000]
                print(f"Agent: tool={expected_tool}, calls={calls}, answer_chars={len(answer)}")
        if guard_log:
            budgets = []
            with guard_log.open("rb") as source:
                source.seek(guard_offset)
                for line in source.read().decode("utf-8", "replace").splitlines():
                    try:
                        message = json.loads(line).get("msg", "")
                    except json.JSONDecodeError:
                        continue
                    match = re.fullmatch(
                        r"genotype model row budget: visible=(\d+) returned=(\d+) "
                        r"redacted=(\d+) prior_answers=(\d+)", message,
                    )
                    if match:
                        budgets.append(tuple(map(int, match.groups())))
            assert budgets and all(visible <= returned for visible, returned, _, _ in budgets), budgets
            assert any(redacted and prior_answers for _, _, redacted, prior_answers in budgets), budgets
            print(f"genotype row guard: {len(budgets)} model boundaries, prior genotype rows redacted")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:18092")
    parser.add_argument("--corpus", type=Path, required=True)
    parser.add_argument("--agent", action="store_true", help="Also require a live model answer")
    parser.add_argument("--export-path", type=Path, help="Save the public GRCh38 VCF for an external validator")
    parser.add_argument("--expected-site-version", help="Require the server's pinned site catalog version")
    parser.add_argument("--guard-log", type=Path,
                        help="Assert live model-boundary row accounting in the isolated server JSON log")
    options = parser.parse_args()
    asyncio.run(run(options.base, options.corpus, agent=options.agent,
                    export_path=options.export_path,
                    expected_site_version=options.expected_site_version,
                    guard_log=options.guard_log))
