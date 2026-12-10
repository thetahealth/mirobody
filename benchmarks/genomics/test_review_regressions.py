"""Regression tests on public data: file classification, site normalization,
PAR and sex handling, genotype redaction in the Agent, and log privacy."""

from __future__ import annotations

import asyncio
import gzip
import io
import csv
from contextlib import asynccontextmanager
from importlib.resources import files
import struct
import unittest
import zipfile
import zlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from deepagents.backends import StateBackend
from deepagents.middleware.summarization import SummarizationMiddleware as DeepSummarizationMiddleware
from langchain.agents.middleware.types import ModelRequest, ModelResponse
from langchain_core.language_models.fake_chat_models import FakeListChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from sqlalchemy.exc import DataError

from mirobody.agent.chat.file import _detect_file_scene
from mirobody.agent import harness
from mirobody.agent.filesystem.backend import PgFilesystemBackend
from mirobody.agent.filesystem.files_backend import ThFilesBackend
from mirobody.agent.middleware.genotype_row_guard import GenotypeRowGuardMiddleware, redact_genotype_history
from mirobody.agent.middleware.genotype_summarization import GenotypeSafeSummarizationMiddleware
from mirobody.agent.tools.genetic_service import TOOL_NAME, validate_query
from mirobody.collect.files.handlers.genetic import GeneticHandler
from mirobody.collect.files.services.genetic_processor import build_from_votes
from mirobody.collect.files.services.genotype_format import sniff_stream
from mirobody.kernel import tools
from mirobody.utils import db
from mirobody.standardize.genotype import normalize, pseudoautosomal_status
from mirobody.standardize.genotype_sites import SiteCatalog


PUBLIC_VCF = Path(__file__).parent / "fixtures/public-hg00096.vcf"
PUBLIC_X = Path(__file__).parent / "fixtures/public-1000g-x.tsv"


class ChatClassificationTests(unittest.TestCase):
    def test_public_vcf_plain_gzip_zip_are_genetic(self) -> None:
        # Padding contains no extra calls; the only genotype rows are the
        # published 1000 Genomes HG00096 CYP2C19 calls in the fixture.
        public = PUBLIC_VCF.read_bytes() + b"##source=1000Genomes HG00096 public truth\n" * 500
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_STORED) as output:
            output.writestr("public.vcf", public)
        cases = (
            ("public.vcf", "text/vcf", public),
            ("public.vcf.gz", "application/gzip", gzip.compress(public, compresslevel=0)),
            ("public.zip", "application/zip", archive.getvalue()),
        )
        for name, mime, data in cases:
            with self.subTest(name=name):
                self.assertGreater(len(data), 16 * 1024)
                self.assertEqual(_detect_file_scene({
                    "file_name": name, "content_type": mime, "content_bytes": data,
                }), "genetic")

    def test_quoted_vendor_rows_without_their_header_are_genetic(self) -> None:
        # MyHeritage and FamilyTreeDNA quote every field. With the column
        # header removed, those rows read as a spreadsheet and went to a model.
        examples = files("mirobody.testing").joinpath("genomics")
        for name in ("hg00096-myheritage.csv", "hg00096-ftdna.csv"):
            lines = examples.joinpath(name).read_text(encoding="utf-8").splitlines()
            rows = [ln for ln in lines if ln and not ln.startswith("#")][1:]
            body = "\n".join('"' + '","'.join(next(csv.reader([r]))) + '"' for r in rows).encode()
            with self.subTest(name=name):
                self.assertTrue(body.startswith(b'"rs'))
                self.assertEqual(_detect_file_scene({
                    "file_name": "raw.csv", "content_type": "text/csv", "content_bytes": body,
                }), "genetic")
                self.assertTrue(GeneticHandler.is_genetic_content(body, "text/csv"))

    def test_classification_is_per_file(self) -> None:
        files = (
            {"file_name": "public.vcf", "content_type": "text/vcf", "content_bytes": PUBLIC_VCF.read_bytes()},
            {"file_name": "notes.txt", "content_type": "text/plain", "content_bytes": b"non-genetic notes"},
        )
        self.assertEqual([_detect_file_scene(file) for file in files], ["genetic", "report"])

    def test_public_vcf_in_bgzf_blocks_is_recognized(self) -> None:
        public = PUBLIC_VCF.read_bytes()

        def block(payload: bytes) -> bytes:
            compressor = zlib.compressobj(wbits=-15)
            compressed = compressor.compress(payload) + compressor.flush()
            size = 18 + len(compressed) + 8
            header = (b"\x1f\x8b\x08\x04\x00\x00\x00\x00\x00\xff\x06\x00BC\x02\x00"
                      + struct.pack("<H", size - 1))
            return header + compressed + struct.pack("<II", zlib.crc32(payload), len(payload))

        bgzf = block(public[:87]) + block(public[87:]) + block(b"")
        self.assertEqual(sniff_stream(io.BytesIO(bgzf)).shape, "vcf")
        with self.assertRaises(ValueError):
            sniff_stream(io.BytesIO(bgzf + b"not another gzip block"))

    def test_public_vcf_with_bed_and_readme_in_zip_is_recognized(self) -> None:
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as output:
            output.writestr("variants.vcf", PUBLIC_VCF.read_bytes())
            output.writestr("regions.bed", "chr10\t94780652\t94781859\n")
            output.writestr("readme.txt", "Public 1000 Genomes HG00096 example\n")
        self.assertEqual(sniff_stream(io.BytesIO(archive.getvalue())).shape, "vcf")
        with zipfile.ZipFile(archive, "a") as output:
            output.writestr("second.vcf", PUBLIC_VCF.read_bytes())
        with self.assertRaises(ValueError):
            sniff_stream(io.BytesIO(archive.getvalue()))
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as output:
            output.writestr("variants.vcf", PUBLIC_VCF.read_bytes())
            output.writestr("second.txt", "# rsid\tchromosome\tposition\tgenotype\nrs4244285\t10\t96541616\tAG\n")
        with self.assertRaises(ValueError):
            sniff_stream(io.BytesIO(archive.getvalue()))

    def test_public_vcf_with_long_wgs_header_is_recognized(self) -> None:
        public = PUBLIC_VCF.read_bytes()
        header, calls = public.split(b"#CHROM", 1)
        long_header = header + b"##source=1000Genomes public HG00096\n" * 5000
        rendered = long_header + b"#CHROM" + calls
        self.assertGreater(len(long_header), 145_000)
        self.assertEqual(sniff_stream(io.BytesIO(rendered)).shape, "vcf")
        self.assertEqual(_detect_file_scene({
            "file_name": "public-long-header.vcf", "content_type": "text/plain",
            "content_bytes": rendered,
        }), "genetic")


class PublicCatalogNormalizationTests(unittest.TestCase):
    def test_public_ancestry_par_raw_region_is_an_explicit_selector(self) -> None:
        self.assertEqual(validate_query({
            "chromosome": "PAR", "start": 170700, "end": 170800, "build": "raw",
        }), ())

    def test_public_hg00096_vcf_alt_subset_of_multiallelic_dbsnp_site(self) -> None:
        row = next(line.split("\t") for line in PUBLIC_VCF.read_text(encoding="utf-8").splitlines()
                   if line.startswith("10\t96541616\t"))
        with SiteCatalog() as catalog:
            self.assertEqual(catalog.version, "dbsnp-b155-common-pgx-candidate")
            site = catalog.lookup(row[2], row[0], int(row[1]))
        self.assertEqual(site["alt"], "A,C,T")
        result = normalize(
            rsid=row[2], chrom=row[0], position=int(row[1]), genotype=row[9],
            site=site, vcf_gt=row[9], vcf_ref=row[3], vcf_alt=row[4],
        )
        self.assertEqual((result.call_status, result.gt), ("called", "1|0"))


class BuildDetectionTests(unittest.TestCase):
    """Votes from real catalog sites, through `normalize`, as the loader counts them."""

    def _votes(self, catalog: SiteCatalog, rows, column: int) -> dict[str, int]:
        votes = {"GRCh37": 0, "GRCh38": 0}
        for row in rows:
            rsid, chrom, ref = row[0], row[1], row[4]
            site = catalog.lookup(rsid, chrom, row[column])
            call = normalize(rsid=rsid, chrom=chrom, position=row[column], genotype=ref * 2, site=site)
            if call.matched_build:
                votes[call.matched_build] += 1
        return votes

    def _sites(self, catalog: SiteCatalog, n: int):
        rows = catalog._conn.execute(
            "SELECT rsid, chrom, pos37, pos38, ref, alt FROM sites "
            "WHERE pos37 <> pos38 AND chrom NOT IN ('X', 'Y', 'MT') AND length(ref) = 1 "
            "ORDER BY rsid LIMIT ?", (n,),
        ).fetchall()
        self.assertEqual(len(rows), n)
        return rows

    def test_twenty_five_sites_name_their_build(self) -> None:
        with SiteCatalog() as catalog:
            rows = self._sites(catalog, 25)
            self.assertEqual(build_from_votes(self._votes(catalog, rows, 2)), "GRCh37")
            self.assertEqual(build_from_votes(self._votes(catalog, rows, 3)), "GRCh38")

    def test_too_few_sites_or_a_mixed_file_stay_unknown(self) -> None:
        with SiteCatalog() as catalog:
            self.assertEqual(build_from_votes(self._votes(catalog, self._sites(catalog, 13), 3)), "unknown")
            rows = self._sites(catalog, 25)
            mixed = self._votes(catalog, rows[:20], 3)
            for build, count in self._votes(catalog, rows[20:], 2).items():
                mixed[build] += count
            self.assertEqual(mixed, {"GRCh37": 5, "GRCh38": 20})
            self.assertEqual(build_from_votes(mixed), "unknown")


class ParCoordinateTests(unittest.TestCase):
    def test_public_grc_and_ensembl_par_boundaries(self) -> None:
        self.assertTrue(pseudoautosomal_status("X", 60001, None))
        self.assertTrue(pseudoautosomal_status("Y", 2649520, None))
        self.assertTrue(pseudoautosomal_status("X", None, 2781479))
        self.assertTrue(pseudoautosomal_status("Y", None, 56887903))
        self.assertFalse(pseudoautosomal_status("X", 2699521, None))
        self.assertFalse(pseudoautosomal_status("Y", None, 2781480))
        self.assertIsNone(pseudoautosomal_status("X", None, None))

    def test_public_1000g_x_calls_respect_par_and_inferred_sex(self) -> None:
        with PUBLIC_X.open(encoding="utf-8") as source:
            rows = list(csv.DictReader((line for line in source if not line.startswith("#")), delimiter="\t"))
        calls = {}
        for row in rows:
            pos = int(row["pos37"])
            site = {"rsid": f"X:{pos}:{row['ref']}:{row['alt']}", "chrom": "X",
                    "pos37": pos, "ref": row["ref"], "alt": row["alt"]}
            calls[pos] = normalize(
                rsid=site["rsid"], chrom="X", position=pos, genotype="", vcf_gt=row["gt"],
                vcf_ref=row["ref"], vcf_alt=row["alt"], site=site, sex="male",
            )
        self.assertEqual((calls[60052].call_status, calls[60052].gt), ("called", "0|1"))
        self.assertEqual((calls[60026].call_status, calls[60026].gt), ("called", "0|0"))
        self.assertEqual((calls[3000679].call_status, calls[3000679].strand_check),
                         ("unresolved", "haploid_conflict"))
        self.assertEqual((calls[3000166].call_status, calls[3000166].zygosity),
                         ("called", "hemizygous"))


class GenotypeRowGuardTests(unittest.TestCase):
    def test_private_summarizer_replaces_the_deepagents_core_slot(self) -> None:
        model = FakeListChatModel(responses=["ok"])
        backend = StateBackend()
        guard = GenotypeRowGuardMiddleware()
        private_summary = GenotypeSafeSummarizationMiddleware(model, backend, guard)

        class StubAgent:
            def with_config(self, _config):
                return self

        with patch("deepagents.graph.create_agent", return_value=StubAgent()) as create_agent:
            harness.assemble(model=model, tools=[], system_prompt="", backend=backend,
                             middleware=[private_summary, guard])
        stack = create_agent.call_args.kwargs["middleware"]
        summarizers = [item for item in stack if item.name == "SummarizationMiddleware"]
        self.assertEqual(summarizers, [private_summary])
        self.assertFalse(any(item.name == "SubAgentMiddleware" for item in stack))

    def test_checkpoint_replay_requires_a_new_bounded_tool_result(self) -> None:
        # rs4244285=AG comes from the pinned public HG00096 VCF above.
        envelope = tools.Envelope(tools.STATUS_OK,
                                  data=[{"rsid": "rs4244285", "genotype": "AG"}],
                                  meta=tools.Meta(row_count=1))
        previous = ToolMessage(name=TOOL_NAME, tool_call_id="previous",
                               content="rs4244285 | AG", artifact=envelope)
        current = ToolMessage(name=TOOL_NAME, tool_call_id="current",
                              content="rs4244285 | AG", artifact=envelope)
        guard = GenotypeRowGuardMiddleware()
        messages = [HumanMessage(content="My public call?"), previous,
                    AIMessage(content="Your rs4244285 genotype is AG."),
                    HumanMessage(content="What is it now?"), current, current]
        guard._record(current)
        guarded, visible, returned, redacted, answers = guard._guard_messages(messages)
        self.assertEqual((visible, returned, redacted, answers), (1, 1, 2, 1))
        self.assertNotIn("AG", guarded[1].content + guarded[2].content + guarded[5].content)
        self.assertIsNone(guarded[1].artifact)
        self.assertEqual(guarded[4].content, current.content)

    def test_memory_redacts_current_result_and_dependent_answer(self) -> None:
        envelope = tools.Envelope(tools.STATUS_OK,
                                  data=[{"rsid": "rs4244285", "genotype": "AG"}],
                                  meta=tools.Meta(row_count=1))
        genotype = ToolMessage(name=TOOL_NAME, tool_call_id="public",
                               content="rs4244285 | AG", artifact=envelope)
        copied = AIMessage(content="The public HG00096 genotype is AG.", tool_calls=[{
            "name": "write_file", "args": {"file_path": "/memo", "content": "rs4244285 AG"},
            "id": "copied", "type": "tool_call",
        }])
        messages = [HumanMessage(content="What is my public call?"), genotype,
                    copied, ToolMessage(name="write_file", tool_call_id="copied", content="Saved AG"),
                    HumanMessage(content="Next question")]
        safe = redact_genotype_history(messages)
        self.assertNotIn("AG", safe[1].content + safe[2].content + safe[3].content)
        self.assertIsNone(safe[1].artifact)
        # The call keeps its id and name, so the redacted result still answers
        # it; only the copied arguments go.
        self.assertEqual([(c["id"], c["name"], c["args"]) for c in safe[2].tool_calls],
                         [("copied", "write_file", {})])
        self.assertEqual(safe[3].tool_call_id, "copied")
        self.assertEqual(safe[4].content, messages[4].content)

    def test_tool_result_without_name_follows_call_id(self) -> None:
        call = AIMessage(content="", tool_calls=[{
            "name": TOOL_NAME, "args": {"rsids": ["rs4244285"]},
            "id": "genetic-call", "type": "tool_call",
        }])
        result = ToolMessage(tool_call_id="genetic-call", content="rs4244285 | AG")
        messages = [HumanMessage(content="Public call?"), call, result,
                    AIMessage(content="The public genotype is AG."),
                    HumanMessage(content="Next question")]
        guarded, visible, returned, redacted, answers = GenotypeRowGuardMiddleware()._guard_messages(messages)
        self.assertEqual((visible, returned, redacted, answers), (0, 0, 1, 1))
        self.assertNotIn("AG", guarded[2].content + guarded[3].content)
        offloaded = redact_genotype_history(messages)
        self.assertNotIn("AG", offloaded[2].content + offloaded[3].content)

    def test_checkpoint_redacts_copied_tool_arguments(self) -> None:
        guard = GenotypeRowGuardMiddleware()
        messages = [
            HumanMessage(content="What is my public call?"),
            ToolMessage(name=TOOL_NAME, tool_call_id="previous", content="rs4244285 | AG"),
            AIMessage(content="Stored the AG call", tool_calls=[{
                "name": "write_file", "args": {"file_path": "/memo", "content": "rs4244285 AG"},
                "id": "copied", "type": "tool_call",
            }]),
            ToolMessage(name="write_file", tool_call_id="copied", content="Saved AG"),
            HumanMessage(content="What is it now?"),
        ]
        safe, visible, returned, redacted, answers = guard._guard_messages(messages)
        self.assertEqual((visible, returned, redacted, answers), (0, 0, 2, 1))
        self.assertNotIn("AG", " ".join(str(message.content) for message in safe))
        self.assertEqual([(c["id"], c["args"]) for c in safe[2].tool_calls], [("copied", {})])
        self.assertEqual(safe[3].tool_call_id, "copied")

    def test_genetic_session_cannot_write_or_reopen_scratch_files(self) -> None:
        guard = GenotypeRowGuardMiddleware()
        previous = ToolMessage(name=TOOL_NAME, tool_call_id="previous", content="rs4244285 | AG")
        history = [HumanMessage(content="Public call?"), previous,
                   HumanMessage(content="Read it later")]
        model = FakeListChatModel(responses=["ok"])
        guard._guard_request(ModelRequest(model=model, messages=history, state={"messages": history}))
        calls: list[str] = []

        def handler(request):
            calls.append(request.tool_call["name"])
            return ToolMessage(name=request.tool_call["name"],
                               tool_call_id=request.tool_call["id"], content="safe")

        for name, args in (
            ("write_file", {"file_path": "/memo", "content": "rs4244285 AG"}),
            ("edit_file", {"file_path": "/memo", "old_string": "A", "new_string": "AG"}),
            ("read_file", {"file_path": "/memo"}),
            ("read_file", {"file_path": "/uploads/../memo"}),
            ("read_file", {"file_path": "/uploads_evil/raw.vcf"}),
            ("grep", {"path": "/conversation_history", "pattern": "AG"}),
            ("ls", {"path": "/"}),
        ):
            request = SimpleNamespace(tool_call={"name": name, "args": args, "id": name})
            refused = guard.wrap_tool_call(request, handler)
            self.assertEqual(refused.status, "error", name)
            self.assertNotIn("AG", refused.content)
        for name, args in (("read_file", {"file_path": "/library/report.pdf"}),
                           ("ls", {"path": "/uploads/"})):
            allowed = SimpleNamespace(tool_call={"name": name, "args": args, "id": "document"})
            self.assertEqual(guard.wrap_tool_call(allowed, handler).content, "safe")
        self.assertEqual(calls, ["read_file", "ls"])

        async def async_handler(_request):
            self.fail("blocked scratch tool reached its handler")

        request = SimpleNamespace(tool_call={"name": "read_file",
                                             "args": {"file_path": "/conversation_history/raw.md"},
                                             "id": "old_history"})
        self.assertEqual(asyncio.run(guard.awrap_tool_call(request, async_handler)).status, "error")

    def test_deepagents_summary_and_history_only_receive_redacted_rows(self) -> None:
        model = FakeListChatModel(responses=["summary"], profile={"max_input_tokens": 32768})
        guard = GenotypeRowGuardMiddleware()
        middleware = GenotypeSafeSummarizationMiddleware(model, StateBackend(), guard)
        envelope = tools.Envelope(tools.STATUS_OK,
                                  data=[{"rsid": "rs4244285", "genotype": "AG"}],
                                  meta=tools.Meta(row_count=1))
        previous = ToolMessage(name=TOOL_NAME, tool_call_id="previous",
                               content="rs4244285 | AG", artifact=envelope)
        current = ToolMessage(name=TOOL_NAME, tool_call_id="current",
                              content="rs4244285 | AG", artifact=envelope)
        guard._record(current)
        messages = [HumanMessage(content="First question"), previous,
                    AIMessage(content="The public genotype was AG."),
                    HumanMessage(content="Query again"), current]
        request = ModelRequest(model=model, messages=messages, state={"messages": messages})
        seen: dict[str, list] = {}

        # deepagents 0.7.48 passes create= to the offload; the stub must take it too.
        def offload(_instance, _backend, history, _session, **_kwargs):
            seen["history"] = history
            return "/conversation_history/public.md"

        def summarize(_instance, history, **_kwargs):
            seen["summary"] = history
            return "Previous query requires a fresh lookup."

        def handler(model_request):
            seen["model"] = model_request.messages
            return ModelResponse(result=[AIMessage(content="done")])

        with (patch.object(middleware, "_should_summarize", return_value=True),
              patch.object(middleware, "_determine_cutoff_index", return_value=3),
              patch.object(DeepSummarizationMiddleware, "_offload_to_backend", offload),
              patch.object(FakeListChatModel, "_call", summarize)):
            result = middleware.wrap_model_call(request, handler)
        for key in ("history", "summary"):
            self.assertNotRegex(" ".join(str(message.content) for message in seen[key]), r"\bAG\b")
            self.assertTrue(all(getattr(message, "artifact", None) is None for message in seen[key]))
        self.assertEqual(seen["model"][-1].content, current.content)
        summary_message = result.command.update["_summarization_event"]["summary_message"]
        self.assertTrue(summary_message.additional_kwargs["genotype_rows_redacted"])

    def test_real_history_serializer_persists_only_redacted_public_rows(self) -> None:
        model = FakeListChatModel(responses=["summary"])
        backend = StateBackend()
        guard = GenotypeRowGuardMiddleware()
        middleware = GenotypeSafeSummarizationMiddleware(model, backend, guard)
        messages = [
            HumanMessage(content="What is the public call?"),
            AIMessage(content="", tool_calls=[{"name": TOOL_NAME,
                                               "args": {"rsids": ["rs4244285"]},
                                               "id": "old-call", "type": "tool_call"}]),
            ToolMessage(tool_call_id="old-call", content="rs4244285 | AG"),
            AIMessage(content="The public call is AG."),
            HumanMessage(content="What now?"),
        ]
        saved: list[str] = []

        def write(_path, content):
            saved.append(content)
            return SimpleNamespace(error=None)

        request = ModelRequest(model=model, messages=messages, state={"messages": messages})
        with (patch.object(middleware, "_should_summarize", return_value=True),
              patch.object(middleware, "_determine_cutoff_index", return_value=4),
              patch.object(middleware, "_create_summary", return_value="Fresh lookup required."),
              patch.object(backend, "download_files", return_value=[]),
              patch.object(backend, "write", side_effect=write)):
            result = middleware.wrap_model_call(
                request, lambda _request: ModelResponse(result=[AIMessage(content="done")]))
        self.assertEqual(len(saved), 1)
        self.assertNotIn("AG", saved[0])
        self.assertNotIn("AG", result.command.update["_summarization_event"]["summary_message"].content)

    def test_old_summary_event_cannot_reopen_raw_history(self) -> None:
        model = FakeListChatModel(responses=["summary"])
        middleware = GenotypeSafeSummarizationMiddleware(model, StateBackend(), GenotypeRowGuardMiddleware())
        previous = ToolMessage(name=TOOL_NAME, tool_call_id="previous", content="rs4244285 | AG")
        messages = [HumanMessage(content="First question"), previous,
                    HumanMessage(content="What now?")]
        request = ModelRequest(model=model, messages=messages, state={
            "messages": messages,
            "_summarization_event": {"cutoff_index": 2,
                                     "summary_message": HumanMessage(content="The AG genotype was found."),
                                     "file_path": "/conversation_history/raw.md"},
        })
        safe = middleware._safe_request(request)
        event = safe.state["_summarization_event"]
        self.assertNotIn("AG", event["summary_message"].content)
        self.assertIsNone(event["file_path"])

    def test_pruned_legacy_summary_is_neutralized_without_tool_history(self) -> None:
        model = FakeListChatModel(responses=["summary"])
        guard = GenotypeRowGuardMiddleware()
        middleware = GenotypeSafeSummarizationMiddleware(model, StateBackend(), guard)
        prior = HumanMessage(content="The AG genotype was found.",
                             additional_kwargs={"lc_source": "summarization"})
        messages = [prior, HumanMessage(content="What now?")]
        request = ModelRequest(model=model, messages=messages, state={
            "messages": messages,
            "_summarization_event": {"cutoff_index": 1,
                                     "summary_message": prior,
                                     "file_path": "/conversation_history/raw.md"},
            "_summarization_session_id": "old-raw-history",
        })
        safe = middleware._safe_request(request)
        self.assertNotIn("AG", safe.messages[0].content)
        self.assertNotIn("AG", safe.state["_summarization_event"]["summary_message"].content)
        self.assertIsNone(safe.state["_summarization_event"]["file_path"])
        self.assertIsNone(safe.state["_summarization_session_id"])
        old_read = SimpleNamespace(tool_call={"name": "read_file", "id": "old-file",
                                             "args": {"file_path": "/conversation_history/raw.md"}})
        self.assertEqual(guard._scratch_refusal(old_read).status, "error")

    def test_async_summary_and_overflow_recovery_redact_genotypes(self) -> None:
        model = FakeListChatModel(responses=["summary"], profile={"max_input_tokens": 32768})
        guard = GenotypeRowGuardMiddleware()
        middleware = GenotypeSafeSummarizationMiddleware(model, StateBackend(), guard)
        envelope = tools.Envelope(tools.STATUS_OK,
                                  data=[{"rsid": "rs4244285", "genotype": "AG"}],
                                  meta=tools.Meta(row_count=1))
        result = ToolMessage(name=TOOL_NAME, tool_call_id="current",
                             content="rs4244285 | AG", artifact=envelope)
        guard._record(result)
        messages = [HumanMessage(content="First question"), result,
                    AIMessage(content="The genotype was AG."),
                    HumanMessage(content="Next question")]
        request = ModelRequest(model=model, messages=messages, state={"messages": messages})
        seen: dict[str, list] = {}

        async def offload(_instance, _backend, history, _session, **_kwargs):
            seen["history"] = history
            return "/conversation_history/public.md"

        def summarize(_instance, history, **_kwargs):
            seen["summary"] = history
            return "A fresh query is needed."

        async def handler(model_request):
            seen["model"] = model_request.messages
            return ModelResponse(result=[AIMessage(content="done")])

        async def run():
            with (patch.object(middleware, "_should_summarize", return_value=True),
                  patch.object(middleware, "_determine_cutoff_index", return_value=3),
                  patch.object(DeepSummarizationMiddleware, "_aoffload_to_backend", offload),
                  patch.object(FakeListChatModel, "_call", summarize)):
                return await middleware.awrap_model_call(request, handler)

        asyncio.run(run())
        for key in ("history", "summary"):
            self.assertNotRegex(" ".join(str(message.content) for message in seen[key]), r"\bAG\b")
        self.assertEqual(seen["model"][-1].content, messages[-1].content)

        async def capture_recovery(_instance, recovery_request, _handler, **_kwargs):
            seen["recovery"] = recovery_request.messages
            return ModelResponse(result=[AIMessage(content="done")]), []

        with patch.object(DeepSummarizationMiddleware, "_acall_with_budget", capture_recovery):
            asyncio.run(middleware._acall_with_budget(request, handler, error=RuntimeError("overflow")))
        self.assertNotIn("AG", " ".join(str(message.content) for message in seen["recovery"]))


class LegacyGenotypeReadTests(unittest.TestCase):
    def test_mislabelled_long_header_and_bgzf_are_not_mounted(self) -> None:
        backend = ThFilesBackend(user_id="public-test", scope="uploads", file_keys=["public-file"])
        public = PUBLIC_VCF.read_text(encoding="utf-8")
        header, calls = public.split("#CHROM", 1)
        long_text = header + "##source=1000Genomes public HG00096\n" * 5000 + "#CHROM" + calls
        rows = [
            {"file_key": "public-file", "file_name": "notes.txt", "file_type": "text/plain",
             "original_text": long_text},
            {"file_key": "public-file", "file_name": "genome.vcf.bgz",
             "file_type": "application/octet-stream", "original_text": ""},
        ]
        with patch("mirobody.agent.filesystem.files_backend.execute_query",
                   new=AsyncMock(return_value=rows)):
            self.assertEqual(len(asyncio.run(backend._files())), 0)

    def test_mislabelled_plain_upload_cannot_be_read_or_downloaded(self) -> None:
        backend = ThFilesBackend(user_id="public-test", scope="uploads", file_keys=["public-file"])
        row = {"path": "/notes.txt", "content": "", "encoding": "utf-8",
               "object_storage_key": "public-file", "created_at": None, "updated_at": None}

        async def run(raw: bytes):
            with (patch.object(backend, "_files", new=AsyncMock(return_value=[row])),
                  patch.object(PgFilesystemBackend, "_get_from_storage",
                               new=AsyncMock(return_value=raw))):
                return await backend.aread("/notes.txt"), await backend.adownload_files(["/notes.txt"])

        blocked_read, blocked_download = asyncio.run(run(PUBLIC_VCF.read_bytes()))
        self.assertEqual(blocked_read.error, "object_storage_read_failed")
        self.assertEqual(blocked_download[0].error, "object_storage_read_failed")
        allowed_read, allowed_download = asyncio.run(run(b"public test control"))
        self.assertIn("public test control", allowed_read.file_data["content"])
        self.assertEqual(allowed_download[0].content, b"public test control")


class DriverLogPrivacyTests(unittest.TestCase):
    def test_genotype_batch_error_logs_counts_without_sql_parameters(self) -> None:
        error = DataError("INSERT INTO th_genotype VALUES (:genotype)",
                          {"genotype": "AG"}, ValueError("bound genotype AG"))

        class Connection:
            async def execute(self, _query, _params):
                raise error

        class Engine:
            @asynccontextmanager
            async def begin(self):
                yield Connection()

        db.use_engines(lambda _config: Engine())
        try:
            with patch.object(db.logger, "error") as logged:
                with self.assertRaises(DataError):
                    asyncio.run(db.execute_query("INSERT INTO th_genotype VALUES (:genotype)",
                                                 {"genotype": "AG"}))
            self.assertFalse(logged.call_args.kwargs["exc_info"])
            self.assertNotIn("AG", str(logged.call_args))
        finally:
            db.use_engines(None)
