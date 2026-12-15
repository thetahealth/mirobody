"""What kind of file is this: its MIME type, and the kind of document it is.

Two questions every stage asks of an upload, answered once. The MIME type
comes from the extension (:func:`guess_mime`); the document kind a reader
handles comes from the name and declared type, then from the bytes
(:func:`kind`).

Every layer calls :func:`guess_mime`: object storage when it sets
`Content-Type` on a PUT, and the agent's VFS when it decides whether to serve
a row as text or base64. Those were three implementations of the same
question (the third was the presigned-URL helper, since deleted), and they
disagreed.

A FIFTH implementation turned up after the first four were merged, and it was
the one that mattered most: `db_utils.get_mime_type`, read at five sites to
decide the `content_type` a stored file carries and the type the model is
handed. It disagreed with this table on `.flac`, `.m4a`, `.rar` and `.wav`
(modern IANA names against the legacy `x-` forms) so within a single deployment
the storage path and the agent path described the same bytes differently. It
was made to delegate here, then deleted: every one of those sites calls
`guess_mime` now. This table wins because its values are already written into
stored objects.

They can only agree if the answer does not come from `mimetypes` alone.
`mimetypes` merges the interpreter's built-in table with the host's
`/etc/mime.types`, so its answers are a property of the MACHINE: measured on
this repo's 41 accepted-or-served extensions, 13 change between a developer
laptop and a bare container, and 9 of those become `application/octet-stream`:
`.docx`, `.pptx`, `.flac`, `.m4a`, `.ogg`, `.flv`, `.wmv`, `.rar`, `.aac`.
`Content-Type` is written into the stored object at PUT time, so that turns the
build host into part of the data: the same upload is served as a spreadsheet
from one deployment and as a download from another.

`MIME_BY_EXT` therefore pins every extension this project accepts (uploads:
`collect/files/services/file_uploader.SUPPORTED_EXTENSIONS`; agent serving:
`agent/filesystem/naming.MULTIMODAL_EXTS`) and `mimetypes` is only the fallback for
everything else. The values are the ones this project already stores: the
legacy `x-` forms (`audio/x-aac`, `video/x-flv`) are kept rather than modernized
to their newer IANA names, because changing one would leave a deployment serving
two different content-types for the same extension depending on upload date.

Two callers hand in different evidence: an upload carries a filename and a
content type; a multipart part on an API often carries neither reliably (a
generic ``application/octet-stream`` and a synthetic name). So classification
is extension/content-type first and magic bytes as the fallback, and the
answer is one of a closed set of kinds the extractor knows how to read.
"""

from __future__ import annotations

import mimetypes
import os
from pathlib import PurePosixPath


# Extension → MIME, pinned so the answer does not depend on the host's
# /etc/mime.types. Covers every extension in SUPPORTED_EXTENSIONS and
# MULTIMODAL_EXTS; `test_content_type.py` fails if one is added there without
# landing here.
MIME_BY_EXT: dict[str, str] = {
    # images
    ".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg",
    ".gif": "image/gif", ".webp": "image/webp", ".bmp": "image/bmp",
    ".tiff": "image/tiff", ".svg": "image/svg+xml",
    ".heic": "image/heic", ".heif": "image/heif",
    # documents
    ".pdf": "application/pdf",
    ".doc": "application/msword",
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ".xls": "application/vnd.ms-excel",
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ".xlsm": "application/vnd.ms-excel.sheet.macroEnabled.12",
    ".xlsb": "application/vnd.ms-excel.sheet.binary.macroEnabled.12",
    ".ppt": "application/vnd.ms-powerpoint",
    ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    # text
    ".txt": "text/plain", ".md": "text/markdown", ".markdown": "text/markdown",
    ".log": "text/plain", ".csv": "text/csv", ".html": "text/html",
    ".htm": "text/html", ".json": "application/json", ".xml": "application/xml",
    ".vcf": "text/vcf",
    # audio
    ".wav": "audio/x-wav", ".mp3": "audio/mpeg", ".aiff": "audio/x-aiff",
    ".aac": "audio/x-aac", ".ogg": "audio/ogg", ".flac": "audio/x-flac",
    ".m4a": "audio/mp4a-latm",
    # video
    ".mp4": "video/mp4", ".mpeg": "video/mpeg", ".mpg": "video/mpeg",
    ".mov": "video/quicktime", ".avi": "video/x-msvideo", ".webm": "video/webm",
    ".flv": "video/x-flv", ".wmv": "video/x-ms-wmv", ".3gpp": "video/3gpp",
    # archives
    ".zip": "application/zip", ".rar": "application/x-rar-compressed",
    ".7z": "application/x-7z-compressed", ".gz": "application/gzip",
    ".bgz": "application/gzip", ".bgzf": "application/gzip",  # BGZF is gzip-compatible
    ".tar": "application/x-tar",
    # types that only the files package's own table used to carry
    ".ico": "image/x-icon", ".tif": "image/tiff", ".mkv": "video/x-matroska",
}


def guess_mime(filename_or_ext: str | None) -> str:
    """MIME type for a filename, a suffix, or a bare extension.

    All three shapes reach this in the codebase (a full path from the VFS, a
    `PurePosixPath.suffix`, and a bare extension from callers that only hold
    the suffix text) so all three are accepted. Unknown types get
    `application/octet-stream`, which is the right answer when there is no
    answer; it was only wrong as a catch-all for extensions we do know.
    """
    raw = str(filename_or_ext or "").strip()
    if not raw:
        return "application/octet-stream"
    ext = PurePosixPath(raw).suffix.lower()
    if not ext:                       # a bare extension, with or without the dot
        ext = "." + raw.lstrip(".").lower()
    if ext in MIME_BY_EXT:
        return MIME_BY_EXT[ext]
    return mimetypes.guess_type("x" + ext)[0] or "application/octet-stream"


#: What `kind` reads as text without a parser, by extension and by declared
#: type.
TEXT_EXTENSIONS: set[str] = {".txt", ".md", ".csv", ".json", ".xml", ".html", ".htm", ".log"}
TEXT_MIME_TYPES: set[str] = {
    "text/plain",
    "text/markdown",
    "text/csv",
    "application/json",
    "text/xml",
    "application/xml",
    "text/html",
}


#: What a model writes where a file's extension goes when it was never told
#: which one, beside the real ones in `MIME_BY_EXT`.
_PLACEHOLDER_EXTS = {".ext", ".extension", ".file"}


def with_extension(generated: str, extension: str) -> str:
    """A model's name for an upload, ending in the upload's own `extension`
    (`.pdf`, or "" for none) whatever extension the model wrote. The model is
    asked for a name, never for a file type: MiniCPM5-2B named a re-read PDF
    `2026-08-28_体检报告_摘要.ext` and another `…_摘要.txt` (the text it was
    shown came as a .txt), and two models then took the name for a second
    file and tried to open it (benchmarks/local_models, 2026-10-07)."""
    stem = generated.strip()
    root, ext = os.path.splitext(stem)
    if root and (ext.lower() in MIME_BY_EXT or ext.lower() in _PLACEHOLDER_EXTS):
        stem = root.rstrip(". ")
    return f"{stem}{extension.lower()}" if stem else ""


def simple_file_type(file_type: str) -> str:
    """A MIME type or extension reduced to the bucket the drive list shows.

    "image", "pdf", "excel" or "csv"; anything else comes back unchanged. The
    frontend picks an icon and a filter off this, so the answer has to be
    stable whether the caller holds a long Office MIME or a bare extension.
    """
    if not file_type:
        return ""
    t = file_type.lower()
    if "image" in t or t in ("png", "jpg", "jpeg", "gif"):
        return "image"
    if "pdf" in t:
        return "pdf"
    if "spreadsheet" in t or "excel" in t or t in ("xlsx", "xls", "xlsm", "xlsb"):
        return "excel"
    if "csv" in t:
        return "csv"
    return file_type


# --- the document kind, by name and type, then by bytes ------------------------------

KIND_PDF = "pdf"
KIND_IMAGE = "image"
KIND_XLSX = "xlsx"
KIND_DOCX = "docx"
KIND_PPTX = "pptx"
KIND_TEXT = "text"

PDF_SUFFIXES: tuple[str, ...] = (".pdf",)
#: `.heic`/`.heif` are what an iPhone camera roll produces; the vision models
#: this project has run accept them natively, so no local transcoding.
IMAGE_SUFFIXES: tuple[str, ...] = (".png", ".jpg", ".jpeg", ".webp", ".gif", ".bmp", ".tif", ".tiff", ".heic", ".heif")
#: openpyxl reads the zip-based formats only; the pre-2007 binary `.xls` is
#: not a supported upload and never was.
XLSX_SUFFIXES: tuple[str, ...] = (".xlsx", ".xlsm")
DOCX_SUFFIXES: tuple[str, ...] = (".docx",)
PPTX_SUFFIXES: tuple[str, ...] = (".pptx",)

_XLSX_MIME = {
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "application/vnd.ms-excel.sheet.macroenabled.12",
}
_DOCX_MIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
_PPTX_MIME = "application/vnd.openxmlformats-officedocument.presentationml.presentation"

#: Every suffix `extract.extract_text` turns into text through a parser or OCR:
#: i.e. the files that SHOULD end up with extracted text. The one source of
#: truth: a hand-copied list once missed `.heic`/`.heif` and `.xlsm`, so a
#: same-turn read did not wait for OCR and handed the model container bytes
#: decoded as prose.
EXTRACTABLE_SUFFIXES: tuple[str, ...] = tuple(
    sorted({*PDF_SUFFIXES, *IMAGE_SUFFIXES, *XLSX_SUFFIXES, *DOCX_SUFFIXES, *PPTX_SUFFIXES})
)

#: The Office formats that predate the zip-based ones. `extract` cannot read
#: them: python-docx, python-pptx and openpyxl all read only the zip formats.
LEGACY_OFFICE_SUFFIXES: tuple[str, ...] = (".doc", ".ppt", ".xls", ".xlsb")

#: A document as opposed to a photo or a recording. Wider than
#: `EXTRACTABLE_SUFFIXES` at one end (the legacy Office formats, which are
#: documents we cannot read) and narrower at the other (no images, which are
#: extractable only through OCR and are served to a model as pictures).
#: A caller deciding "serve text or serve bytes" wants THIS set: handing a
#: reader `.xls` container bytes decoded as prose is worse than telling them
#: the file could not be read.
DOCUMENT_SUFFIXES: tuple[str, ...] = tuple(sorted({
    *PDF_SUFFIXES, *XLSX_SUFFIXES, *DOCX_SUFFIXES, *PPTX_SUFFIXES, *LEGACY_OFFICE_SUFFIXES
}))


def _ext(filename: str | None) -> str:
    return os.path.splitext(str(filename or ""))[1].lower()


def _ct(content_type: str | None) -> str:
    return (content_type or "").split(";")[0].strip().lower()


def is_pdf(filename: str | None, content_type: str | None = None) -> bool:
    return _ct(content_type).startswith("application/pdf") or _ext(filename) in PDF_SUFFIXES


def is_image(filename: str | None, content_type: str | None = None) -> bool:
    return _ct(content_type).startswith("image/") or _ext(filename) in IMAGE_SUFFIXES


def is_xlsx(filename: str | None, content_type: str | None = None) -> bool:
    return _ct(content_type) in _XLSX_MIME or _ext(filename) in XLSX_SUFFIXES


def is_docx(filename: str | None, content_type: str | None = None) -> bool:
    return _ct(content_type) == _DOCX_MIME or _ext(filename) in DOCX_SUFFIXES


def is_pptx(filename: str | None, content_type: str | None = None) -> bool:
    return _ct(content_type) == _PPTX_MIME or _ext(filename) in PPTX_SUFFIXES


def is_text(filename: str | None, content_type: str | None = None) -> bool:
    """Plain-text-ish: decodable without a parser."""
    return _ct(content_type) in TEXT_MIME_TYPES or _ct(content_type).startswith("text/") or _ext(filename) in TEXT_EXTENSIONS


# --- magic bytes --------------------------------------------------------------------

def looks_pdf(data: bytes) -> bool:
    return data[:5] == b"%PDF-"


#: The sizes a BMP's DIB header can have (core, info, V2 to V5, OS/2 2.x). Two
#: letters alone are not a bitmap: `BMI,Weight,Date` and `BMD L1-L4` open text
#: files, and the bytes outrank the name, so a weight log went to the vision model.
_BMP_HEADER_SIZES = frozenset({12, 40, 52, 56, 64, 108, 124})


def looks_image(data: bytes) -> bool:
    return (
        data[:3] == b"\xff\xd8\xff"  # JPEG
        or data[:4] == b"\x89PNG"
        or data[:4] == b"GIF8"
        or (data[:4] == b"RIFF" and data[8:12] == b"WEBP")
        or (data[:2] == b"BM" and int.from_bytes(data[14:18], "little") in _BMP_HEADER_SIZES)
    )


def zip_kind(data: bytes) -> str | None:
    """Which Office-family document a zip is, by the part names near its start:
    ``xl/`` (workbook), ``word/`` (document), ``ppt/`` (presentation). ``None``
    for anything else: including a zip that is none of them."""
    if data[:2] != b"PK":
        return None
    head = data[:65536]
    if b"xl/" in head:
        return KIND_XLSX
    if b"word/" in head:
        return KIND_DOCX
    if b"ppt/" in head:
        return KIND_PPTX
    return None


#: The brands of an `ftyp` box that make the file a HEIF image: an iPhone photo
#: declares `heic`, a generic HEIF file `mif1` or `msf1`. Pillow cannot decode
#: either without a plugin this project does not install, so such a photo
#: reaches the vision model as it was uploaded and must say what it is.
_HEIC_BRANDS = frozenset({b"heic", b"heix", b"hevc", b"hevx", b"heim", b"heis"})
_HEIF_BRANDS = frozenset({b"mif1", b"msf1"})


def image_mime(filename: str | None, content_type: str | None, data: bytes) -> str:
    """The image's MIME type, from its bytes when they say, else the declared
    type, else the name's, else PNG."""
    if data[:4] == b"\x89PNG":
        return "image/png"
    if data[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if data[:4] == b"GIF8":
        return "image/gif"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    if data[4:8] == b"ftyp" and data[8:12] in _HEIC_BRANDS:
        return "image/heic"
    if data[4:8] == b"ftyp" and data[8:12] in _HEIF_BRANDS:
        return "image/heif"
    declared = _ct(content_type)
    if declared.startswith("image/"):
        return declared
    named = guess_mime(_ext(filename)) if _ext(filename) else ""
    return named if named.startswith("image/") else "image/png"


def kind(filename: str | None, content_type: str | None = None, data: bytes | None = None) -> str | None:
    """The document kind, or ``None`` when nothing here can read it.

    Name and type first; bytes when given and the name/type said nothing
    (or lied: a `.pdf` whose bytes are a JPEG is an image).
    """
    if data:
        if looks_pdf(data):
            return KIND_PDF
        if looks_image(data):
            return KIND_IMAGE
        zipped = zip_kind(data)
        if zipped:
            return zipped
    if is_pdf(filename, content_type):
        return KIND_PDF
    if is_image(filename, content_type):
        return KIND_IMAGE
    if is_xlsx(filename, content_type):
        return KIND_XLSX
    if is_docx(filename, content_type):
        return KIND_DOCX
    if is_pptx(filename, content_type):
        return KIND_PPTX
    if is_text(filename, content_type):
        return KIND_TEXT
    return None


def is_extractable(filename: str | None, content_type: str | None = None) -> bool:
    """Whether this file is turned into text by a parser or OCR (so it should
    end up with extracted text): everything but plain text and the unknown."""
    return kind(filename, content_type) not in (None, KIND_TEXT)


def is_convertible(filename: str | None, content_type: str | None = None, data: bytes | None = None) -> bool:
    """Same question as `is_extractable`, with the bytes allowed to answer for a
    mislabelled part."""
    return kind(filename, content_type, data) not in (None, KIND_TEXT)
