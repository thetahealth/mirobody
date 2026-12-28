"""`/uploads/` and `/library/` as read-only projections of `th_files`.

These two mounts used to be COPIES. `_sync_session_uploads` and
`_sync_user_library` ran on every chat turn, selected the authoritative answer
out of `th_files`, and wrote pointer rows into `deep_agent_workspace`: path,
mime, hash, and the extracted text copied column-for-column. The copy bought
nothing on the read path, because the sync queried `th_files` every turn anyway;
what it bought was a second place for the truth to live, and that is what let a
deleted health document keep answering.

So the rows come from `th_files` now, and `is_del = false` is in the query. No
sync, no pointer rows, no deletion to propagate, and no reconciliation pass to
remember to write.

**Only the two fetch methods change.** Everything about how a file is READ:
extracted text for ppt/xlsx, a native file block for PDF on a capable model,
base64 from object storage for images and audio, the lazy first-read extraction,
the multimodal size cap: lives in `PgFilesystemBackend.aread` and is inherited
untouched. That is deliberate: that logic encodes provider quirks (Anthropic
rejecting a `{'type':'file'}` block from a text payload, qwen/deepseek 400ing on
PDF blocks) which are expensive to relearn. The row shape those methods consume
is reproduced exactly, including `encoding` via the same `_is_text_mime` rule
`register_blob` used.

"""

from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import PurePosixPath
from typing import Any

from mirobody.collect import GeneticHandler
from mirobody.kernel.ops import is_driver_exception
from mirobody.kernel.infra.db import execute_query
from .backend import PgFilesystemBackend, _is_text_mime
from .naming import disambiguate, guess_mime, safe_basename

logger = logging.getLogger(__name__)

# Kept from the sync functions this replaces, for the same reasons: `ls` returns
# paths and nothing else, so an unbounded history is hundreds of names in one
# tool result.
_MAX_LIBRARY_FILES = 200
_MAX_SESSION_FILES = 50
_ARCHIVE_MIMES = frozenset({"application/zip", "application/x-zip-compressed",
                           "application/gzip", "application/x-gzip"})


class ThFilesBackend(PgFilesystemBackend):
    """A stored-file scope, sourced from `th_files` instead of a mirror table."""

    def __init__(
        self,
        *,
        user_id: str,
        scope: str,                     # "uploads" | "library"
        file_keys: list[str] | None = None,
        supports_file_block: bool = False,
        turn_names: dict[str, str] | None = None,
        supports_image: bool = True,
    ):
        if scope not in ("uploads", "library"):
            raise ValueError(f"ThFilesBackend scope must be uploads|library, got {scope!r}")
        # The row key is the file, and `/uploads/` narrows by the keys this
        # request named rather than by session.
        super().__init__(user_id=user_id, scope=scope,
                         supports_file_block=supports_file_block, supports_image=supports_image)
        self._keys = [str(k) for k in (file_keys or [])][:_MAX_SESSION_FILES]
        # file_key -> the name THIS request attached the file under. `/uploads/`
        # uses it rather than `th_files.file_name`, which is not stable: the
        # upload pass asks an LLM for a descriptive name and overwrites the
        # column DURING the turn, concurrently with the agent. That column is
        # the right name for `/library/`, discovered by `ls`, and the wrong one
        # here: `attachment_reminder` has already told the model the request's
        # name, so a rename mid-turn turned that path into `file_not_found`.
        self._turn_names = {str(k): str(v) for k, v in (turn_names or {}).items() if v}

    # ── the projection ───────────────────────────────────────────────────────

    def _row_from_file(self, r: dict[str, Any], path: str) -> dict[str, Any]:
        """Shape one `th_files` row into what the inherited read path expects."""
        name = PurePosixPath(path).name
        mime = r.get("file_type") or guess_mime(name)
        text = str(r.get("original_text") or "")
        return {
            "path": path,
            # `content` is the extracted text: served directly for ppt/xlsx, used
            # for grep on binaries, and the fallback for PDF on text-only models.
            "content": text,
            # Same rule register_blob used, so aread's branches behave identically.
            "encoding": "utf-8" if _is_text_mime(mime, name) else "base64",
            "content_size": int(r.get("text_length") or len(text.encode("utf-8"))),
            "mime_type": mime,
            "scope": self._scope,
            # The bytes still live in object storage; this is the key aread fetches.
            "object_storage_key": r.get("file_key"),
            "content_hash": r.get("content_hash") or "",
            "file_key": r.get("file_key"),
            "source": "user_upload",
            "created_at": r.get("created_at"),
            "updated_at": r.get("updated_at") or r.get("created_at"),
        }

    def _unreadable(self, exc: Exception) -> list[dict[str, Any]]:
        logger.warning("stored-file projection failed: scope=%s error_type=%s", self._scope, type(exc).__name__,
                       exc_info=not is_driver_exception(exc))
        return []

    async def _texts(self, keys: list[str]) -> dict[str, str]:
        """The extracted text of these files."""
        if not keys:
            return {}
        rows = await execute_query(
            query="""
            SELECT file_key, decrypt_content(original_text) AS original_text
              FROM th_files
             WHERE COALESCE(query_user_id, user_id) = :uid AND is_del = false AND file_key = ANY(:keys)
            """,
            params={"uid": self._user_id, "keys": keys},
        )
        return {str(r["file_key"]): str(r.get("original_text") or "") for r in rows or []}

    async def _files(self, wanted: Callable[[str], bool] = lambda _path: False) -> list[dict[str, Any]]:
        """Live `th_files` rows of this record for this scope, newest first,
        de-duped by name, with the text of the `wanted` paths.

        Only those texts are decrypted, and those a genotype export could be
        in: decrypting all of them took 140 ms of every `ls` and every read in
        a library of 200 reports, against 3 for their names (2026-12-28).

        The record is `query_user_id` (the uploader's own id when unset): a file
        a care-circle member filed into this record has the member as
        `user_id`, so filtering on the uploader hid it, the turn's own
        attachment included, from every turn about this record."""
        params: dict[str, Any] = {"uid": self._user_id}
        if self._scope == "uploads":
            if not self._keys:
                return []
            placeholders = ", ".join(f":k{i}" for i in range(len(self._keys)))
            for i, k in enumerate(self._keys):
                params[f"k{i}"] = k
            # No text requirement: a file attached to THIS turn is routinely read
            # before the background extraction lands, and aread extracts on
            # demand. The library below does require text, because a row with no
            # text is not yet worth listing in a long history.
            where = f"AND file_key IN ({placeholders})"
            limit = _MAX_SESSION_FILES
        else:
            where = "AND original_text IS NOT NULL AND original_text <> ''"
            if self._keys:
                placeholders = ", ".join(f":x{i}" for i in range(len(self._keys)))
                for i, k in enumerate(self._keys):
                    params[f"x{i}"] = k
                # This request's own attachments belong to /uploads/, not history.
                where += f" AND file_key NOT IN ({placeholders})"
            limit = _MAX_LIBRARY_FILES
        params["limit"] = limit

        try:
            rows = await execute_query(
                query=f"""
                SELECT file_key, decrypt_content(file_name) AS file_name, file_type,
                       content_hash, text_length, created_at, updated_at
                  FROM th_files
                 WHERE COALESCE(query_user_id, user_id) = :uid AND is_del = false
                   AND scene IS DISTINCT FROM 'genetic' {where}
                   AND NOT EXISTS (
                       SELECT 1 FROM th_genotype_set g WHERE g.file_key = th_files.file_key
                   )
                 ORDER BY created_at DESC
                 LIMIT :limit
                """,
                params=params,
            ) or []
            texts = await self._texts([str(r["file_key"]) for r in rows if not r.get("text_length")
                                       or GeneticHandler.may_be_text(r.get("file_type"))])
        except Exception as exc:
            return self._unreadable(exc)

        seen: set[str] = set()
        found: list[tuple[dict[str, Any], str]] = []
        for r in rows:
            # Before 1.5.2 a compressed genotype attachment could be saved as
            # scene=report. Its name or MIME is the only cheap signal before a
            # read, so do not mount archive containers at all. Plain exports
            # with cached text can be identified by their declared header.
            stored_name = str(r.get("file_name") or "").lower()
            pinned_name = str(self._turn_names.get(str(r.get("file_key") or "")) or "").lower()
            if (stored_name.endswith((".gz", ".bgz", ".bgzf", ".zip"))
                    or pinned_name.endswith((".gz", ".bgz", ".bgzf", ".zip"))
                    or str(r.get("file_type") or "").lower() in _ARCHIVE_MIMES):
                continue
            original_text = texts.get(str(r.get("file_key") or ""), "")
            if original_text and GeneticHandler.is_genetic_content(
                original_text[:GeneticHandler.SNIFF_BYTES], str(r.get("file_type") or "")
            ):
                continue
            # `/uploads/` names this turn's attachments by the name the request
            # carried; only `/library/` reads the (rewritable) stored name. See
            # `_turn_names` in __init__ for why the column cannot be trusted here.
            pinned = self._turn_names.get(str(r.get("file_key") or ""))
            base = safe_basename(pinned or r.get("file_name") or r.get("file_key") or "")
            if not base:
                continue
            # Newest wins; a repeat name is tagged with its key rather than
            # shadowing the older file. The tag goes before the suffix
            # (`naming.disambiguate`): "lab.pdf__thf_<key>" ended in no known
            # suffix, so the read skipped extraction and sent the bytes as an
            # octet-stream block, which qwen and DeepSeek answer with a 400.
            if base in seen:
                key = str(r.get("file_key") or "")
                # The whole key when two share their last eight characters.
                base = next((name for name in (disambiguate(base, key), disambiguate(base, key, width=None))
                             if name not in seen), "")
                if not base:
                    continue
            seen.add(base)
            found.append((r, f"/{base}"))
        try:
            texts |= await self._texts([key for r, path in found if wanted(path)
                                        and (key := str(r.get("file_key") or "")) not in texts])
        except Exception as exc:
            return self._unreadable(exc)
        return [self._row_from_file({**r, "original_text": texts.get(str(r.get("file_key") or ""), "")}, path)
                for r, path in found]

    # ── the two seams the read path goes through ─────────────────────────────

    async def _fetch_row(self, file_path: str) -> dict[str, Any] | None:
        want = "/" + PurePosixPath(str(file_path or "")).name
        for row in await self._files(want.__eq__):
            if row["path"] == want:
                return row
        return None

    async def _fetch_rows_under(self, prefix: str, *, text: bool = False) -> list[dict[str, Any]]:
        p = str(prefix or "/")
        rows = await self._files(lambda _path: text)
        if p in ("", "/"):
            return rows
        return [r for r in rows if r["path"].startswith(p)]

    async def _get_from_storage(self, key: str) -> bytes | None:
        raw = await super()._get_from_storage(key)
        # Legacy plain uploads may have neither a genetic scene nor cached
        # text. The content itself is the final read/download boundary.
        if raw is not None and GeneticHandler.is_genetic_content(raw, None):
            logger.info("stored-file genotype read refused: scope=%s", self._scope)
            return None
        return raw
