from __future__ import annotations

from mirobody.collect.files.services.report_date import resolve_report_date
import abc
import asyncio
import hashlib
import logging
import re
import uuid
from dataclasses import dataclass
from typing import Any
from collections.abc import Awaitable, Callable

# `fastapi` lives in the [app] extra, but file parsing is advertised engine
# functionality: a bare `pip install mirobody` must import this module. Every
# use below is an annotation, so PEP 563 (the __future__ import) keeps them as
# strings and the real symbol is only needed by type checkers.
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from fastapi import UploadFile

    from mirobody.collect.files.services.file_abstract_extractor import FileAbstractExtractor
    from mirobody.collect.files.services.file_uploader import FileUploader
    from mirobody.collect.files.services.indicator_extractor import IndicatorExtractor
    from mirobody.collect.files.services.temp_file_manager import TempFileManager
from mirobody.collect.files.errors import UploadError, failure_reason, reason_phrases, say
from mirobody.documents.extract import PartialText
from mirobody.kernel.ops import is_driver_exception
from mirobody.kernel.infra.config.llm import no_provider_message, resolve_route
from mirobody.kernel.infra.config.served import ModelNotReady, still_loading, wait_until_loaded
from mirobody.kernel.i18n import localize
from mirobody.kernel.req_ctx import request_language
from mirobody.kernel.tasks import spawn

logger = logging.getLogger(__name__)

@dataclass
class FileProcessingContext:
    file: UploadFile
    user_id: str
    message_id: str | None
    query: str = ""
    query_user_id: str = ""
    progress_callback: Callable[[int, str], Awaitable[None]] | None = None
    file_key: str | None = None
    skip_upload_oss: bool = False
    original_filename: str | None = None
    #: Why text extraction produced nothing, when it raised: set by
    #: `_extract_original_text`, read by `process`. A report photo with no
    #: vision provider used to pass through here as a success with empty text.
    extraction_error: str = ""
    #: The same reason as phrases, for the file row (`errors.Phrases`).
    extraction_phrases: list | None = None
    #: An image whose text, as the vision model answered it, holds no number
    #: (`numberless_image_text`): set by `_extract_original_text`, told to
    #: the person if no reading comes of it.
    numberless_image: bool = False

    @property
    def target_user_id(self) -> str:
        return self.query_user_id if self.query_user_id else self.user_id
    
    @property
    def filename(self) -> str:
        return self.original_filename or self.file.filename
        
    @property
    def content_type(self) -> str | None:
        return self.file.content_type


#: Any digit, full-width ones included.
_DIGIT = re.compile(r"\d")


def numberless_image_text(type_name: str, text: str) -> bool:
    """Whether `text`, an image's as the vision model answered it, holds no
    number at all. A report photo always prints one, and a model that cannot
    read the photo describes it instead: Ollama's `gemma4:e2b` failed the
    vision probe and its uploads read 0 rows (#338), and a stand-in answering
    "The image shows a sheet of paper with some printed text. I cannot make
    out the details." filed the photo 已处理 with nothing under 指标. The
    probe applies the same test (`agent/probe._vision`, "5.4" in the text).
    A photo with no text at all is "" here (`documents.ocr.NO_TEXT`), not
    this; a note in words alone is, and costs only a second read."""
    return type_name == "image" and bool(text.strip()) and not _DIGIT.search(text)


def _no_answer_reason() -> list:
    """Why no model answered an extraction, as `errors.Phrases`: no text
    entry is routable (the sentence names the key to set), the routed local
    model is still loading, or the routed one's call failed. ONE route
    is tried, never a second: config.llm.yaml states it ("selection happens
    once; a failed call is reported, never retried elsewhere")."""
    route = resolve_route("text")
    if route is None:
        return [{"text": no_provider_message("text")}]
    if still_loading(route):
        return [{"key": "indicator_extraction_failed"}, *reason_phrases(ModelNotReady(route.model))]
    return [{"key": "indicator_extraction_failed"},
            {"key": "model_returned_error", "params": {"alias": route.alias, "model": route.model}}]


def _unread_parts_reason(unread: int, parts: int) -> list:
    """Why a file whose other parts were stored is still marked failed: the
    model did not answer for `unread` of its `parts`, so their readings are
    missing. On 2026-12-08 one page's call was dropped after 377 s, its 15
    rows were lost and the file read 已处理; failed, it offers Reprocess."""
    route = resolve_route("text")
    model = [{"key": "model_returned_error", "params": {"alias": route.alias, "model": route.model}}] if route else []
    return [{"key": "indicator_extraction_partial", "params": {"unread": unread, "parts": parts}}, *model]


class BaseFileHandler(abc.ABC):
    def __init__(
        self,
        uploader: FileUploader | None = None,
        temp_manager: TempFileManager | None = None,
        indicator_extractor: IndicatorExtractor | None = None,
        abstract_extractor: FileAbstractExtractor | None = None,
    ) -> None:
        self.uploader = uploader
        self.temp_manager = temp_manager
        self.indicator_extractor = indicator_extractor
        self.abstract_extractor = abstract_extractor

    async def process(self, ctx: FileProcessingContext) -> dict[str, Any]:
        """Template method for file processing"""
        unique_filename = None  # Track file_key even if processing fails
        try:
            language = request_language()
            
            await ctx.file.seek(0)
            if not await ctx.file.read(1):
                raise UploadError.phrase("file_empty", "temp_file_manager")

            # 1. Generate unique filename if needed
            unique_filename = self._get_unique_filename(ctx)
            
            # 2. Upload or Get URL (Common step, but can be overridden or skipped by subclasses)
            full_url = await self._handle_upload(ctx, unique_filename, language)

            # 3. The text, stored on the row at once, and the abstract
            result_data = await self._process_content(ctx, unique_filename, language)

            # 4.5. Auto-start background indicator extraction for any handler that returns original_text
            original_text = result_data.get("original_text")
            if not (original_text and original_text.strip()) and ctx.extraction_error:
                # The file is stored, but nothing could be read out of it and
                # we know why. Reporting success here rendered "indicators:
                # none" over a working-looking upload (#68); the failure and
                # its reason belong on the upload itself.
                phrases = [{"key": "document_not_read"},
                           *(ctx.extraction_phrases or [{"text": ctx.extraction_error}])]
                raise UploadError(say(phrases, language), phrases)
            if original_text and original_text.strip() and self.indicator_extractor:
                result_data["extracting"] = self._start_background_indicator_extraction(
                    original_text=original_text,
                    user_id=int(ctx.target_user_id),
                    file_name=ctx.filename,
                    file_key=unique_filename,
                    message_id=ctx.message_id,
                    numberless_image=ctx.numberless_image,
                )

            # 5. Construct final response
            return self._build_response(ctx, result_data, unique_filename, full_url, language)
            
        except Exception as e:
            return await self._handle_error(ctx, e, unique_filename)

    def _get_unique_filename(self, ctx: FileProcessingContext) -> str:
        if ctx.file_key:
            return ctx.file_key
        
        # Default unique filename generation with web_uploads prefix
        extension = ctx.file.filename.split('.')[-1].lower() if '.' in ctx.file.filename else "bin"
        return f"web_uploads/{str(uuid.uuid4())}.{extension}"

    async def _handle_upload(self, ctx: FileProcessingContext, unique_filename: str, language: str) -> str:
        """The stored file's URL: uploaded here, or signed afresh when the
        caller stored the file already (`skip_upload_oss`). A failed upload
        raises: answered with "", the upload reported success over a file that
        was never stored."""
        await self._progress(ctx, 35, "uploading_file", language)
        if not ctx.skip_upload_oss:
            full_url = await self.uploader.upload_file_and_get_url(ctx.file, unique_filename, ctx.content_type)
            logger.info("upload stored: file_key=%s", unique_filename)
            return full_url

        from mirobody.kernel.infra.config.storage import get_storage_client

        # The file is stored; a URL that cannot be signed now is signed again
        # when the file list is read (`drive_listing.regenerate_file_url`).
        try:
            full_url, err = await get_storage_client().generate_signed_url(unique_filename, content_type=ctx.content_type)
        except Exception as e:
            logger.warning("signing a stored file's url failed: file_key=%s error_type=%s", unique_filename,
                           type(e).__name__, exc_info=not is_driver_exception(e))
            return ""
        if err:
            logger.warning("signing a stored file's url failed: file_key=%s", unique_filename)
        return full_url or ""

    async def _extract_original_text(self, ctx: FileProcessingContext) -> tuple[str | None, str | None]:
        """
        Read the upload's bytes and extract original text.

        SHA256 dedup lives inside
        ``FileAbstractExtractor.extract_file_original_text`` (one cache for
        every extraction consumer, not a per-handler copy). The hash is
        computed here because callers persist it on the ``th_files`` row,
        which is what makes the next upload of the same bytes a cache hit.

        Returns:
            Tuple of (original_text, content_hash), or (None, None) on empty
            content / extraction failure. A text with pages missing
            (`PartialText`) comes without its hash: stored under it, it would
            be what the next upload of these bytes reads instead of the pages.
        """
        try:
            await ctx.file.seek(0)
            file_content = await ctx.file.read()

            if not file_content:
                logger.warning("upload is empty: message_id=%s", ctx.message_id)
                return None, None

            content_hash = hashlib.sha256(file_content).hexdigest()

            original_text = await self.abstract_extractor.extract_file_original_text(
                file_content=file_content,
                file_type=self.get_type_name(),
                filename=ctx.filename,
                content_type=ctx.content_type,
            )
            if isinstance(original_text, PartialText):
                logger.warning("text extracted with pages missing: message_id=%s missing_page_count=%d",
                               ctx.message_id, len(original_text.missing_pages))
                return original_text, None
            if numberless_image_text(self.get_type_name(), original_text):
                # Stored under the hash, this answer is what the same photo
                # read as after the model was replaced: a re-upload and a
                # reprocess take the text by the bytes' hash (#338).
                logger.warning("image text holds no number: message_id=%s char_count=%d", ctx.message_id,
                               len(original_text))
                ctx.numberless_image = True
                return original_text, None
            return original_text, content_hash

        except Exception as e:
            logger.error("text extraction failed: message_id=%s error_type=%s", ctx.message_id, type(e).__name__,
                         exc_info=not is_driver_exception(e))
            ctx.extraction_error = failure_reason(e)
            ctx.extraction_phrases = reason_phrases(e)
            return None, None

    async def _abstract(self, ctx: FileProcessingContext, original_text: str | None, language: str) -> tuple[str, str]:
        """`(abstract, file_name)` for the upload: read off its text by the text
        model, or for an image with no text, off the image by the vision model;
        the fallback sentence, under the upload's own name, when neither answered."""
        file_abstract, file_name = "", ctx.filename
        try:
            if original_text and original_text.strip():
                if await asyncio.to_thread(still_loading, resolve_route("text")):
                    # The summary is a nicety; waiting on a model the router
                    # is still downloading held the upload 307 s (#275).
                    logger.info("abstract skipped: the text model is still loading: message_id=%s", ctx.message_id)
                    return self.abstract_extractor.fallback_abstract(ctx.filename, self.get_type_name()), ctx.filename
                file_abstract, file_name = await self.abstract_extractor.abstract_from_text(
                    original_text, ctx.filename, language)
            elif self.get_type_name() == "image" and not ctx.extraction_error:
                await ctx.file.seek(0)
                file_abstract, file_name = await self.abstract_extractor.describe_image(
                    bytes(await ctx.file.read()), ctx.filename)
        except Exception as e:
            logger.warning("abstract failed: message_id=%s error_type=%s", ctx.message_id, type(e).__name__,
                           exc_info=not is_driver_exception(e))
        if not file_abstract:
            return self.abstract_extractor.fallback_abstract(ctx.filename, self.get_type_name()), ctx.filename
        return file_abstract, file_name

    async def _progress(self, ctx: FileProcessingContext, percent: int, key: str, language: str,
                        module: str = "file_processor") -> None:
        if ctx.progress_callback:
            await ctx.progress_callback(percent, localize(key, language, module))

    async def _process_content(self, ctx: FileProcessingContext, unique_filename: str, language: str) -> dict[str, Any]:
        """The upload's text and its abstract, the same for every kind of
        document: a PDF, a photo, a workbook, a Word file or a text. The text
        is written to the row as soon as it is read: a chat attachment's row
        exists before processing starts, and the agent reads the text there.
        Indicator extraction starts from `original_text` in `process`."""
        await self._progress(ctx, 55, "extracting_content", language)
        original_text, content_hash = await self._extract_original_text(ctx)
        if original_text:
            await self._save_original_text_to_db(
                file_key=unique_filename,
                original_text=original_text,
                text_length=len(original_text),
                content_hash=content_hash or "",
            )
        await self._progress(ctx, 70, "extracting_abstract", language)
        file_abstract, file_name = await self._abstract(ctx, original_text, language)
        await self._progress(ctx, 90, f"{self.get_type_name()}_processing_success", language)
        return {
            "raw": original_text or "",
            "file_abstract": file_abstract,
            "file_name": file_name,
            "original_text": original_text or "",
            "text_length": len(original_text) if original_text else 0,
            "content_hash": content_hash or "",
        }

    @abc.abstractmethod
    def get_type_name(self) -> str:
        pass

    def _build_response(
        self, 
        ctx: FileProcessingContext, 
        result_data: dict[str, Any], 
        unique_filename: str, 
        full_url: str, 
        language: str
    ) -> dict[str, Any]:
        
        response = {
            "success": True,
            "message": localize(f"{self.get_type_name()}_processing_success", language, "file_processor"),
            "type": self.get_type_name(),
            "filename": ctx.filename,
            "full_url": full_url,
            "message_id": ctx.message_id,
            "file_key": unique_filename,
        }
        
        # Merge specific result data
        response.update(result_data)
        
        # Optional: add url_thumb if same as full_url
        if "url_thumb" not in response and full_url:
            response["url_thumb"] = full_url
            
        return response

    async def _handle_error(self, ctx: FileProcessingContext, e: Exception, file_key: str | None = None) -> dict[str, Any]:
        """The failed upload's answer, its reason included: "Image processing
        failed" alone sent the reporter of #68 into the server logs for a
        cause that was one sentence long ("no vision provider: set one of
        these keys"). The reason is `failure_reason`'s, never a driver's or a
        vendor's message."""
        language = request_language()
        phrases = reason_phrases(e)
        reason = say(phrases, language)
        logger.error("file processing failed: message_id=%s file_key=%s error_type=%s", ctx.message_id, file_key,
                     type(e).__name__, exc_info=not is_driver_exception(e))

        user_message = localize(f"{self.get_type_name()}_processing_failed", language, "file_processor")
        return {
            "success": False,
            "message": localize("with_reason", language, "file_processor", what=user_message, reason=reason),
            "status": "error",
            "message_id": ctx.message_id,
            "filename": ctx.filename,
            "error": reason,
            "error_phrases": phrases,
            "type": self.get_type_name(),
            "raw": f"Processing failed: {ctx.filename}",
            "file_key": file_key or "",  # Include file_key even on failure
        }

    # ── Shared indicator extraction methods (used by pdf, image, text, etc.) ──

    @staticmethod
    def _indicator_extraction_enabled() -> bool:
        """`ENABLE_INDICATOR_EXTRACTION`: 0 skips the LLM extraction pass.

        config.yaml and docs/file-processing.md have both documented this switch
        for a long time and NOTHING read it, so a deployment that set it to 0 (
        to stop paying for an extraction call on a bulk import, say, or to keep
        a document store text-only) got extraction anyway. It is the single
        most expensive step in the upload path (one LLM call per file), which
        makes a silently-ignored off switch an unbudgeted bill rather than a
        cosmetic defect.

        Defaults to enabled, which is what every existing deployment already
        gets. The file itself, its text and its search index are unaffected;
        only the indicator rows are not produced.
        """
        from mirobody.kernel.infra.config import safe_read_cfg

        raw = safe_read_cfg("ENABLE_INDICATOR_EXTRACTION", "1").strip().lower()
        return raw not in ("0", "false", "no", "off")

    def _start_background_indicator_extraction(
        self,
        original_text: str,
        user_id: int,
        file_name: str,
        file_key: str,
        message_id: str | None = None,
        numberless_image: bool = False,
    ) -> bool:
        """Start indicator extraction in the background; whether it started,
        which is whether the file is filed `processing` rather than done.

        `message_id` is the upload session the file arrived in; it is how the
        task's two progress events find the client's WebSocket (see
        `_push_upload_event`). A chat-channel upload has no such session and
        passes None: the agent asks about the date instead.
        `numberless_image`: `numberless_image_text` held for this text.
        """
        if not self._indicator_extraction_enabled():
            logger.info("indicator extraction off (ENABLE_INDICATOR_EXTRACTION=0): file_key=%s", file_key)
            return False

        # `spawn` holds the task: the handler is discarded once `process`
        # returns, and a task only it referenced could be collected mid-run.
        spawn(
            self._async_extract_indicators(
                original_text=original_text,
                user_id=user_id,
                file_name=file_name,
                file_key=file_key,
                message_id=message_id,
                numberless_image=numberless_image,
            ),
            name="indicator-extraction",
        )
        logger.info("indicator extraction started: file_key=%s", file_key)
        return True

    @staticmethod
    async def _push_upload_event(message_id: str | None, event: dict[str, Any]) -> None:
        """Tell the client that uploaded this file what extraction found.

        The upload socket is per user and outlives the upload (it heartbeats),
        so a background task can still reach the page that sent the file,
        which is what lets the Data page ask "which date?" the moment the
        answer is known instead of on the next reload. Silent when the socket
        is gone or the upload had no session (chat channel): the file row
        carries the same facts and the page reads them on its next visit.
        """
        if not message_id:
            return
        try:
            from mirobody.collect.files.file_upload_manager import get_websocket_file_upload_manager

            manager = get_websocket_file_upload_manager()
            session = manager.upload_sessions.get(message_id) or {}
            payload = {**event, "messageId": message_id, "sessionId": session.get("session_id", "")}
            await manager.send_message_by_message_id(message_id, payload)
        except Exception as e:
            logger.debug("upload event not delivered: message_id=%s event=%s error_type=%s",  # phi: ok one of the two event types above
                         message_id, event.get("type"), type(e).__name__)

    async def _async_extract_indicators(
        self,
        original_text: str,
        user_id: int,
        file_name: str,
        file_key: str,
        message_id: str | None = None,
        numberless_image: bool = False,
    ) -> None:
        """Background task: extract indicators from text and update th_files.

        Two steps, two events. The date is probed FIRST (one small model call,
        a few seconds) and announced as `report_date_detected`, so the Data
        page can ask about a missing date while the 15-25 s indicator
        extraction is still running; `extraction_completed` follows with the
        count stored and the date the readings were actually filed under.

        A file that completes with no reading says so on its row
        (`notice_phrases`), and why when it is known: `numberless_image`, the
        vision model's text for the image held no number. It read 已处理 like
        a file whose readings were stored (#338).
        """
        from mirobody.collect.files.services.content_formatter import ContentFormatter
        from mirobody.collect.files.services.file_db_service import FileDbService

        filed = None
        formatted_raw = original_text
        failed: list | None = None
        dated = False
        try:
            # A model the router is still downloading: say so after a load's
            # length rather than wait out a download on each of the two calls
            # below, the row reading 已处理 with no readings meanwhile (#275).
            await wait_until_loaded(resolve_route("text"))
            probed = await self.indicator_extractor.probe_report_date(original_text)
            probe_dt, probe_source = await resolve_report_date(str(user_id), probed, message_id=message_id)
            probe_report = {"report_date": probe_dt.strftime("%Y-%m-%d %H:%M:%S"), "date_source": probe_source}
            # On the file row now, not after extraction: the bar's answer
            # (set_file_report_date) reads and writes this row, and the
            # readings that land later look here for a manual date.
            await FileDbService.rows_ready(message_id)
            if await FileDbService.gone(file_key, message_id):
                logger.info("file deleted before extraction, nothing written: file_key=%s", file_key)
                return
            await FileDbService.update_file_content(file_key, probe_report)
            dated = True
            await self._push_upload_event(message_id, {
                "type": "report_date_detected", "file_key": file_key, "file_name": file_name, **probe_report,
            })

            filed = await self.indicator_extractor.extract_indicators_from_text(
                original_text, user_id, file_key, report_date=(probe_dt, probe_source), message_id=message_id)
            if await FileDbService.gone(file_key, message_id):
                # Deleted while the model read it: the delete erased the
                # file's readings before these were written, so they go here.
                # Checked after writing, not only before, so a delete landing
                # between a check and the write cannot leave them behind.
                from mirobody.collect import observations
                from mirobody.collect.files.services.report_date import file_source_ref

                erased_count = await observations.erase(str(user_id), source_ref=file_source_ref(file_key))
                logger.info("file deleted during extraction, its readings erased: file_key=%s count=%d", file_key,
                            erased_count)
                return
            # Three kinds of "zero indicators", told apart (#68). The file is
            # stored either way, but the UI must not render 1 and 2 like 3.
            #   1. no provider can do structured extraction: configuration
            #   2. a provider was selected and its call failed: see the log
            #   3. a model read the document and found none: normal
            if filed.answer is None:
                failed = _no_answer_reason()
            elif filed.unread_parts:
                failed = _unread_parts_reason(filed.unread_parts, filed.parts)
            if filed.answer is not None and filed.indicators:
                formatted_raw = ContentFormatter.format_parsed_content(
                    file_results=[{"type": self.get_type_name(), "raw": original_text}],
                    file_names=[file_key],
                    llm_responses=[filed.answer],
                    indicators_list=[filed.indicators],
                )
        except Exception as e:
            # The fourth kind, and the one that got away: extraction RAISED
            # (a write that stored nothing, the bytearray bug #B-1) and the
            # row was written `status: completed` over an empty list.
            failed = [{"key": "indicator_extraction_failed"}, *reason_phrases(e)]
            logger.error("indicator extraction failed: file_key=%s error_type=%s", file_key, type(e).__name__,
                         exc_info=not is_driver_exception(e))

        stored_count = filed.stored if filed else 0
        if message_id and stored_count:
            # One batch's card value printed again on a sibling screenshot
            # (#301): this file may just have written one. Safe to call once
            # per file of a batch; the duplicate sweep itself decides whether
            # there is anything to retract.
            try:
                from mirobody.collect import observations

                await observations.retract_batch_duplicates(str(user_id), message_id)
            except Exception as e:
                logger.warning("batch duplicate sweep failed: file_key=%s error_type=%s", file_key,
                               type(e).__name__, exc_info=not is_driver_exception(e))
        failed_reason = say(failed) if failed else ""
        status = "failed" if failed else "completed"
        report = filed.report if filed else None
        notice = None
        if not stored_count:
            if dated:
                # The probe's date is for readings that never came: its
                # upload-time stand-in asked 日期待确认 of a file with nothing
                # to date (#338).
                report = {"report_date": "", "date_source": ""}
            if not failed:
                notice = [{"key": "no_readings_found"},
                          *([{"key": "image_text_has_no_numbers"}] if numberless_image else [])]
        await FileDbService.rows_ready(message_id)
        await self._update_file_indicators(
            file_key=file_key,
            formatted_raw=formatted_raw,
            indicators_count=stored_count,
            failed_reason=failed_reason,
            failed_phrases=failed,
            report=report,
            notice_phrases=notice,
        )
        await self._push_upload_event(message_id, {
            "type": "extraction_completed", "file_key": file_key, "file_name": file_name,
            "indicators_count": stored_count,
            "failed": bool(failed_reason),
            **(report or {}),
        })
        logger.info("indicator extraction finished: file_key=%s stored_count=%d status=%s", file_key, stored_count,
                    status)

    async def _save_original_text_to_db(
        self,
        file_key: str,
        original_text: str,
        text_length: int,
        content_hash: str,
    ):
        """The text onto the file's row, as soon as it is read. Not onto a row
        deleted meanwhile: a delete during extraction is one click, and the
        text of a deleted file is exactly what the person asked to be rid of.
        Every other statement that writes `th_files` already says so."""
        try:
            from mirobody.kernel.infra.db import execute_query

            sql = """
                UPDATE th_files
                SET original_text = encrypt_content(:original_text),
                    text_length = :text_length,
                    content_hash = :content_hash,
                    updated_at = NOW()
                WHERE file_key = :file_key AND is_del = false
            """

            await execute_query(
                sql,
                params={
                    "file_key": file_key,
                    "original_text": original_text,
                    "text_length": text_length,
                    "content_hash": content_hash,
                },
            )

        except Exception as e:
            logger.warning("saving a file's text failed: file_key=%s error_type=%s", file_key, type(e).__name__,
                           exc_info=not is_driver_exception(e))

    async def _update_file_indicators(
        self,
        file_key: str,
        formatted_raw: str,
        indicators_count: int,
        failed_reason: str = "",
        report: dict[str, str] | None = None,
        failed_phrases: list | None = None,
        notice_phrases: list | None = None,
    ):
        """Update th_files with indicator extraction results.

        `failed_reason` marks the file `status: failed` (the files API maps it
        to `upload_status: "failed"`), so an extraction that could not run:
        e.g. zero LLM keys: is not presented as a processed file. A later
        successful extraction on the same file_key writes `completed`, which
        clears an earlier failure.

        `report` (`report_date` + `date_source`) is the date the readings were
        filed under and whether it was read off the document or is the upload
        time standing in. Extraction runs after the upload has already
        completed, so the file row is the only place the UI can learn this
        from, it is what the Data page reads to ask "which date?" (#53).

        `notice_phrases` (`errors.Phrases`) is what a completed file with no
        reading says about it, in the language of the page reading the row;
        None clears an earlier one, so a reprocess that finds readings drops it.
        """
        try:
            from mirobody.collect.files.services.file_db_service import FileDbService

            updates = {
                "raw": formatted_raw,
                "indicators_count": indicators_count,
                "processed": True,
                "status": "failed" if failed_reason else "completed",
                "notice_phrases": notice_phrases,
            }
            if failed_reason:
                updates["error"] = failed_reason
                # Said in the reader's language by the files list; None
                # clears an earlier failure's phrases, which would win.
                updates["error_phrases"] = failed_phrases
            if report:
                updates.update(report)

            await FileDbService.update_file_content(
                file_key=file_key,
                updates=updates,
            )

        except Exception as e:
            logger.warning("recording a file's readings failed: file_key=%s error_type=%s", file_key,
                           type(e).__name__, exc_info=not is_driver_exception(e))

