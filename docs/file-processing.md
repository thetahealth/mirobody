# File Processing Module Guide

## Overview

This module provides comprehensive health data file processing capabilities, including file upload, health indicator extraction, and file deletion. The system uses a modular design, supports multiple file types, and provides real-time progress feedback.

## Table of Contents

- [Supported File Types](#supported-file-types)
- [File Upload](#file-upload)
  - [WebSocket Upload (Recommended)](#websocket-upload-recommended)
  - [REST API Upload](#rest-api-upload)
- [Processing Flow](#processing-flow)
- [Health Indicator Extraction](#health-indicator-extraction)
- [File Deletion](#file-deletion)
- [Reprocessing a File](#reprocessing-a-file)
- [API Reference](#api-reference)
- [Data Models](#data-models)
- [Error Handling](#error-handling)
- [Best Practices](#best-practices)
- [Code Examples](#code-examples)

---

## Supported File Types

| File Type | MIME Type | Handler | Description |
|-----------|-----------|---------|-------------|
| PDF | `application/pdf` | `PDFHandler` | Multi-page parallel processing with automatic health indicator extraction |
| Images | `image/*` | `ImageHandler` | `.jpg`, `.jpeg`, `.png`, `.gif`, `.bmp`, `.webp`, `.heic`, `.heif`, `.tif`, `.tiff`; downscaled and OCR'd, then the same extraction path as PDF |
| Genetic Data | Raw genotype export, `.txt` / `.csv` / VCF: WeGene, 23andMe, AncestryDNA, MyHeritage, FTDNA; plain, gzip, BGZF, or a ZIP holding one VCF with bounded BED/TXT sidecars | `GeneticHandler` | Recognised by its column header; uploaded rows enter `th_genotype_set` / `th_genotype` and become queryable only after atomic activation. The old `th_series_data_genetic` table is migration input only. See [genetics.md](genetics.md) |
| Apple Watch ECG | `.csv`, the `electrocardiograms/ecg_YYYY-MM-DD.csv` shape an Apple Health export writes | `AppleEcgHandler` | Recognised by its header (`Name`, `Date of Birth`, `Recorded Date`, `Classification`, `Symptoms`, `Software Version`, `Device`, `Sample Rate`, then `Lead`, `Unit`); no model ever sees it. One reading, the rhythm classification (LOINC 8601-7), filed as a device reading under the recording's own offset; the ~15,360 microvolt samples that follow are never read past, never sent anywhere, never stored. `Name` and `Date of Birth` are read and discarded |
| Text | `text/*` | `TextHandler` | `.txt`, `.md`, `.csv`, `.json`, `.xml`, `.html`, `.htm`, `.log` decoded directly, same extraction path as PDF |
| Excel | OOXML | `ExcelHandler` | `.xlsx`, `.xlsm` read with openpyxl as markdown tables under a row budget. `.xls` and `.xlsb` are refused at upload: openpyxl reads only the zip formats |
| Word / PowerPoint | OOXML | `DocumentHandler` | `.docx`, `.pptx` as markdown (headings, paragraphs, tables, slides) |

Two lists, and they are not the same list.
`collect/files/services/file_uploader.SUPPORTED_EXTENSIONS` is the UPLOAD
accept-list, checked by `POST /files/upload` and by the WebSocket's
`upload_start` before a byte is taken: it also holds the genotype containers
(`.vcf`, `.gz`, `.zip`). What a file can be READ as is
`mirobody/kernel/file_types.py`: `EXTRACTABLE_SUFFIXES` (15, through a parser
or OCR) plus `TEXT_EXTENSIONS` (8, decoded directly) is the 23 the README
counts, and the handler is chosen by `file_types.kind` (the name, the declared
type and the first bytes), so a photo sent as `application/octet-stream` is
still a photo. A file it names no kind for fails with "File type not
supported". When this table and that module disagree, the module is the
contract.

Whatever the handler, the TEXT of a document comes from one place:
`mirobody/documents/` (`detect.kind` by extension, content type and, when
those lie, the bytes; `extract.extract_text` by kind). A PDF gives up its
embedded text layer page by page; a page goes to the vision model instead,
one image at a time, when that layer is too thin to trust
(`extract.MIN_PAGE_TEXT`), or when BOTH its raster images cover most of the
page (`extract.SCAN_IMAGE_AREA_FRACTION`) AND its own text sits outside
those images rather than on them (`extract.MAX_OVERLAID_SCAN_CHARS`, from
where each character's box falls, not a render). A scanned lab table
stamped with a checkup centre's header and footer is this case: the header
and footer sit in the margin, outside the image, so the page still goes to
OCR despite a text layer long enough to otherwise look usable, and that
header or footer text is folded back in only if the vision model did not
already read it off the rendered page. A letterhead or watermark image
behind a born-digital report's real text, or a scan a prior OCR pass
already made searchable, draws its own text ON the image instead, and that
text prints values, so it stays on that exact text layer rather than paying
for a model call that could misread a digit the layer already has right.
Text on the image with no digit in it is a watermark laid over a scan
(`CONFIDENTIAL PATIENT RECORD …`), not the page's content, and the page
goes to OCR (#317). A photo is downscaled
and OCR'd; a spreadsheet or Word file never reaches a model at all. A
text-layer page also carries its tables as HTML, laid out from where
the layer's characters sit (`extract._layer_tables`), so the table rules read
a born-digital report's tables without a model, whichever model reads the
rest (a vendor's included, which then gets only what the rules left). With a
document-OCR model routed, a text page whose layer lays out no table is also
rendered for that model's tables pass, and a scan's tables come from it. The
result is cached by content hash through `th_files`, so the same
bytes are never OCR'd twice, and the file summary is generated from that text
rather than from the file.

---

## File Upload

### WebSocket Upload (Recommended)

WebSocket upload provides real-time progress feedback, ideal for large file uploads and scenarios requiring real-time status updates.

#### Endpoint

```
ws://<host>/ws/upload-health-report?token=<auth_token>
```

#### Connection Flow

```mermaid
sequenceDiagram
    participant Client
    participant Server
    
    Client->>Server: WebSocket connection + token
    Server->>Client: connection_established
    Client->>Server: upload_start (file info)
    Server->>Client: upload_start (confirmation)
    loop File chunks
        Client->>Server: upload_chunk (base64 data)
        Server->>Client: file_progress (progress update)
    end
    Server->>Client: file_received (file reception complete)
    Server->>Client: upload_progress (processing progress)
    Server->>Client: upload_completed (the FILE is stored)
    Server->>Client: report_date_detected (the report's own date, if any)
    Server->>Client: extraction_completed (indicator count, and whether it failed)
```

`upload_completed` and `extraction_completed` answer different questions, and a
client needs both: the first says the file arrived and is readable, the second
says whether anything could be extracted from it. Extraction runs after the
upload has already completed, so a client that stops listening at
`upload_completed` will render a stored file as a finished one.

The file row says the same. A file whose readings are still being extracted
(or whose genotype is still loading) is filed `upload_status: "processing"`,
and the background task turns it `complete` or `failed` with its reason. A
row still `processing` an hour after it last changed was left by a task that
died, a restart for instance; the files list reports it `failed`, "processing
stopped before it finished", and it can be reprocessed (see
[Reprocessing a File](#reprocessing-a-file)).

What the server holds the client to:

- `upload_start` declares every file once, by a name of its own; a start
  that declares none, a blank name or one name twice is refused. Files are
  received and the upload counted complete by name, and processing starts
  once every declared name has arrived whole.
- A chunk for a name the start did not declare fails the upload.
- A failed upload (a chunk that is not base64, an index outside its count,
  an undeclared name) stays failed: further chunks are refused, and its
  `upload_end` answers `error`. Start it again with `upload_start`.
- Once processing has taken the files, a late chunk changes nothing, and
  `upload_end` answers `completed`.
- A tab that reconnects under its `connectionId` takes the connection over:
  the old socket is closed, and nothing it still sends reaches the upload.
  Its last chunk sent again on the new socket, while the old socket's
  handler was still at work on it, does not start processing twice.

An upload can be cancelled until its files are filed: `POST
/api/v1/data/delete-files` with its `message_id` and no `file_keys`. Nothing
of it is filed, its stored objects are deleted, and the socket that sent it
receives `{"type": "upload_cancelled", "messageId": ..., "status":
"cancelled"}` in place of `upload_completed`.

#### Message Types

##### 1. Upload Start (upload_start)

Client sends:
```json
{
    "type": "upload_start",
    "messageId": "unique-message-id",
    "sessionId": "session-id",
    "query": "user notes",
    "query_user_id": "target-user-id",
    "files": [
        {
            "filename": "report.pdf",
            "contentType": "application/pdf",
            "size": 1024000
        }
    ]
}
```

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| type | string | ✅ | Must be "upload_start" |
| messageId | string | ❌ | Unique message ID, auto-generated if not provided |
| sessionId | string | ✅ | Session ID |
| query | string | ❌ | User notes or query text |
| query_user_id | string | ❌ | Target user ID for proxy uploads |
| files | array | ✅ | Array of file metadata, one entry per file, each with a `filename` no other entry has |

Server response:
```json
{
    "type": "upload_start",
    "messageId": "generated-message-id",
    "sessionId": "session-id",
    "status": "uploading",
    "progress": 0,
    "message": "Ready to receive 1 files",
    "files": [...]
}
```

##### 2. Upload Chunk (upload_chunk)

Client sends:
```json
{
    "type": "upload_chunk",
    "messageId": "message-id",
    "filename": "report.pdf",
    "chunk": "<base64-encoded-data>",
    "chunkIndex": 0,
    "totalChunks": 10,
    "contentType": "application/pdf",
    "fileSize": 1024000
}
```

Server response:
```json
{
    "type": "file_progress",
    "messageId": "message-id",
    "filename": "report.pdf",
    "progress": 10.0,
    "status": "uploading",
    "message": "Uploading report.pdf: 10.0%"
}
```

##### 3. File Received (file_received)

```json
{
    "type": "file_received",
    "messageId": "message-id",
    "filename": "report.pdf",
    "status": "received",
    "message": "File report.pdf received successfully",
    "size": 1024000
}
```

##### 4. Upload Progress (upload_progress)

```json
{
    "type": "upload_progress",
    "messageId": "message-id",
    "status": "processing",
    "progress": 65,
    "message": "Starting to analyze health indicators in report.pdf...",
    "filename": "report.pdf",
    "timestamp": "2024-01-15T10:30:00.000Z"
}
```

##### 5. Upload Completed (upload_completed)

```json
{
    "type": "upload_completed",
    "messageId": "message-id",
    "status": "completed",
    "progress": 100,
    "message": "Processing completed: 1 files successful",
    "successful_files": 1,
    "failed_files": 0,
    "total_files": 1,
    "results": {
        "success": true,
        "message": "File processing completed",
        "type": "pdf",
        "url_thumb": ["https://..."],
        "url_full": ["https://..."],
        "files": [
            {
                "filename": "report.pdf",
                "type": "pdf",
                "url_thumb": "https://...",
                "url_full": "https://...",
                "file_key": "uploads/xxx.pdf",
                "file_size": 1024000,
                "file_abstract": "Health report summary...",
                "file_name": "2024 Annual Health Report",
                "success": true
            }
        ]
    }
}
```

##### 6. Report Date Detected (report_date_detected)

Sent as soon as the report's own date has been probed — seconds after upload,
while the 15-25 s indicator extraction is still running — so the client can ask
about a missing date without waiting for the whole extraction.

```json
{
    "type": "report_date_detected",
    "file_key": "uploads/xxx.pdf",
    "file_name": "2024 Annual Health Report",
    "report_date": "2024-03-29 00:00:00",
    "date_source": "document"
}
```

`date_source` is `document` when the date was read off the report itself, and
`upload` when none was found and the upload time is standing in as a
placeholder. A client should offer to correct the second case.

##### 7. Extraction Completed (extraction_completed)

**This is the event that says whether extraction worked**, and the only one
that does. `upload_completed` above reports that the FILE arrived and is
stored — it says `1 files successful` even when every model call failed, because
the file is genuinely stored and readable either way.

```json
{
    "type": "extraction_completed",
    "file_key": "uploads/xxx.pdf",
    "file_name": "2024 Annual Health Report",
    "indicators_count": 145,
    "failed": false,
    "report_date": "2024-03-29 00:00:00",
    "date_source": "document"
}
```

`failed: true` means extraction could not run — no provider is configured, or
every call to the configured one errored. The sentence explaining which is on
the file row (`error`, from `GET /api/v1/health-indicators/files`); the file
itself is stored and readable. `failed: false` with `indicators_count: 0` is a
different and ordinary outcome: a document that genuinely has no indicators in
it. A client must not render the first two like the third — that is what made a
green row over an empty list, with the cause visible only in server logs.

Nor the third like a file whose readings were stored. The files listing marks
it `no_readings: true` (a genotype file, which loads variants, never is) and
gives `notice`, in the language of the page reading the list, when the reason
is known: an image whose text, as the vision model answered it, holds no number
is the answer of a model that does not read images, and the notice says to
check it with `mirobody doctor --probe` and reprocess the file. Such a text is
not stored under the file's content hash, so the reprocess and a re-upload read
the image again instead of taking the old answer. A file that stored nothing
also drops the date the probe gave it (`report_date` and `date_source` come
back empty), so the client does not ask which date readings that never came
belong to.

##### 8. Heartbeat (ping/pong)

Client sends:
```json
{
    "type": "ping"
}
```

Server response:
```json
{
    "type": "pong",
    "timestamp": "2024-01-15T10:30:00.000Z"
}
```

#### Timeout Mechanism

| Type | Duration | Description |
|------|----------|-------------|
| Idle Timeout | 5 minutes | Auto-disconnect when no activity |
| Upload Timeout | 30 minutes | Extended timeout during active uploads |
| Heartbeat | 30 seconds | Recommended ping interval |

---

### REST API Upload

REST API provides a simple file upload method, suitable for simple scenarios or applications that don't require real-time progress.

#### Endpoint

```http
POST /files/upload
Content-Type: multipart/form-data
Authorization: Bearer <token>
```

#### Request Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| files | File[] | ✅ | List of files to upload |
| folder | string | ❌ | Custom folder prefix, defaults to 'uploads' |

#### Response Example

```json
{
    "code": 0,
    "msg": "All 2 files uploaded successfully",
    "data": [
        {
            "file_url": "https://storage.example.com/uploads/20240115_xxx.pdf",
            "file_name": "report.pdf",
            "file_key": "uploads/20240115_xxx.pdf",
            "file_size": 1024000,
            "file_type": "application/pdf",
            "upload_time": "2024-01-15T10:30:00.000Z",
            "duration": null
        }
    ]
}
```

#### Response Codes

| Code | Description |
|------|-------------|
| 0 | All uploads successful |
| 1 | Partial or complete failure |

---

## Processing Flow

### Architecture Overview

```
┌───────────────────────────────────────────────────────────────┐
│                         File Upload                           │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐        │
│  │  WebSocket  │    │  REST API   │    │   Direct    │        │
│  │   Upload    │    │   Upload    │    │   Upload    │        │
│  └──────┬──────┘    └──────┬──────┘    └──────┬──────┘        │
│         │                  │                  │                │
│         └──────────────────┼──────────────────┘                │
│                            ▼                                   │
│                   ┌─────────────────┐                          │
│                   │  FileProcessor  │                          │
│                   └────────┬────────┘                          │
│                            │                                   │
│         ┌──────────────────┼──────────────────┐                │
│         ▼                  ▼                  ▼                │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐          │
│  │ PDFHandler  │   │ImageHandler │   │ TextHandler │   ...    │
│  └──────┬──────┘   └──────┬──────┘   └──────┬──────┘          │
│         │                  │                  │                │
│         └──────────────────┼──────────────────┘                │
│                            ▼                                   │
│                  ┌───────────────────┐                         │
│                  │IndicatorExtractor │                         │
│                  └─────────┬─────────┘                         │
│                            ▼                                   │
│                   ┌─────────────────┐                          │
│                   │    Database     │                          │
│                   │  (th_messages,  │                          │
│                   │  th_observation)│                          │
│                   └─────────────────┘                          │
└───────────────────────────────────────────────────────────────┘
```

### Processing Steps

#### 1. File Upload Phase (0-30%)

- Receive file data
- Validate file type and size
- Generate unique file identifier
- Upload to object storage (S3/OSS)

#### 2. File Type Recognition (30-35%)

`FileHandlerFactory` picks the handler:

```python
# Handler selection
1. GeneticHandler  - a genotype export, by its content
2. detect.kind     - pdf, image, xlsx, docx/pptx, text: by name, declared type and bytes
3. none            - "File type not supported"
```

#### 3. Content Processing Phase (35-90%)

Every kind but a genotype export takes the same steps (`BaseFileHandler`),
reported in each file's share of the batch's progress:

```
35%: storing the file (a failed upload fails the file)
55%: extracting its text (`documents.extract_text`, cached by content hash)
70%: generating its abstract and a name (the text model; an image with no
     text is described by the vision model)
90%: done; indicator extraction starts in the background
```

#### 4. Indicator Extraction (after the upload completes)

- The report's date is probed first and sent as `report_date_detected`
- The table rules read every table; the model reads what they left
- The readings are written as observations (`th_observation`, coded on the
  way in), the file row records the count STORED, and `extraction_completed`
  says whether it worked: rows read and none stored fail the file with the reason
- The user's health profile is refreshed

---

## Health Indicator Extraction

### Description

The system uses Large Language Models (LLM) to automatically identify and extract health indicator data from medical reports.

### Configuration

```yaml
# config.yaml
ENABLE_INDICATOR_EXTRACTION: 1  # Set to 1 to enable indicator extraction
```

### Supported Indicator Types

- Complete Blood Count (WBC, RBC, Hemoglobin, etc.)
- Biochemistry (Liver function, Kidney function, Lipids, etc.)
- Physical Examination (Blood pressure, Heart rate, Weight, etc.)
- Tumor Markers
- Thyroid Function
- Other Medical Test Indicators

### Extraction Result Format

```json
{
    "indicators": [
        {
            "original_indicator": "White Blood Cell Count",
            "value": "6.5",
            "unit": "10^9/L",
            "reference_range": "4.0-10.0",
            "status": "normal"
        },
        {
            "original_indicator": "Hemoglobin",
            "value": "145",
            "unit": "g/L",
            "reference_range": "120-160",
            "status": "normal"
        }
    ],
    "content_info": {
        "date_time": "2024-01-15",
        "institution": "XX Hospital"
    },
    "file_abstract": "January 2024 health report including CBC, comprehensive metabolic panel..."
}
```

### Report Date

`content_info.date_time` becomes the `start_time`/`end_time` of every reading
extracted from the file. A row keeps a date of its own only when the rows
print at least two different ones (a log, a table by day): a check-up book
read a page at a time had a page's print date put on two of its rows. When the document shows no date (or one the parser
cannot read), the readings are filed under the user's current time — and that
fallback is **labelled**, not silent: each reading's `comment` JSON and the
file row carry `date_source`:

| `date_source` | Meaning |
|---------------|---------|
| `extracted` | Read off the document |
| `upload_time` | The upload time stood in; nothing on the document gave a date |
| `manual` | Set through the endpoint below |

The labelling exists because extraction runs one file at a time. A report
photographed as three screenshots shows its date on the first page only, and
"page 2 of the same report" is indistinguishable from "a second report whose
date did not come out" — so nothing is inherited automatically. The files
listing (`GET /api/v1/data/uploaded-files`) exposes `report_date`,
`date_source` and `date_confirmed` per file; the web client asks about
`upload_time` files and offers the dates read from the other files of the same
upload (same `created_source_id`, or uploaded within a few minutes of it — the
web client opens one upload session per file).

```http
POST /api/v1/health-indicators/file-date
Content-Type: application/json
Authorization: Bearer <token>

{"file_key": "20260903103000_ab12cd34", "report_date": "2025-08-15"}
```

The date is looked up before the indicators, in its own small model call, and
the upload WebSocket carries two events after `upload_completed`:
`report_date_detected` (`file_key`, `report_date`, `date_source`, seconds after
the upload) and `extraction_completed` (adds `indicators_count`); both carry
the upload's `sessionId`, which is how the web client groups the files of one
multi-select into one prompt. In chat, the agent's `ask_user` tool asks the
question instead (naming the files in `report_date_for`); the reply is parsed
and applied on resume — the same rule as the endpoint below.

Moves every reading of that file to the date (`date_source: manual`) and
answers `{"file_key", "report_date", "moved", "skipped"}` — `skipped` counts
readings whose indicator already had a row on that date, which stay put rather
than overwrite it. Omit `report_date` to keep the upload time and stop the
prompt (`date_confirmed: true`). A file uploaded into someone else's record
needs that member's care-circle **write** grant; otherwise the file is reported
as not found.

### Data Storage

Extracted indicator data is stored in the observation model (`th_observation`
and its coding tables, `mirobody/schema/30_observations.sql`). The write
goes through `collect/observations.py:ingest` — the one writer of those tables —
which freezes the extraction as read (`th_extraction`), stores every field as
printed, codes each row and skips a row the same file already wrote. A
deleted file's rows are erased with it (the privacy path), so a re-upload
after a delete writes them fresh:

| Column | Description |
|-------|-------------|
| user_id | The person the file was uploaded into |
| name_text / value_text / unit_text / ref_text / flag_text | As printed on the report, never translated or edited |
| value_kind / value_num / comparator / unit_ucum | The typed layer derived from the text (`mirobody.standardize.parse_value`) |
| observed_start / observed_end / tz / local_date | The report date (see above), the zone it was placed in, and the local day computed once |
| source_kind / source_ref | `file` / `th_files:<file_key>`: the handle back to the original document |
| extraction_id | The frozen `th_extraction` row holding the model's output verbatim |
| note_text | The extractor's note, encrypted at rest |
| (th_coding_current) code / series_id / outcome / reason | The LOINC code and series, or why there is none (`needs-input`, `refused`) |

A `needs-input` reading waits for a person. `FPG 4.76` on a slip that prints no
unit is fasting glucose in mg/dL (1558-6) or in mmol/L (14771-0), and only
someone who knows the lab can say which:

```http
POST /api/v1/health-indicators/confirm-code
Content-Type: application/json
Authorization: Bearer <token>

{"id": 4182, "code": "14771-0", "unit": "mmol/L"}
```

`id` is the reading's row id from the readings payload. The answer is kept for
the printed name (`th_coding_alias`, scoped to that record), so every reading
printed with it is recoded at once and later uploads are coded the same way.
A printed unit still picks the mass or moles sibling of the confirmed code.
For a quantity missing its required unit, supply `unit` explicitly; a code
alone returns an error instead of filing an incomparable number. The unit
is a correction of this reading, written as a new observation that amends
the original. The response's `id` names that new row. Other readings and
later uploads missing a unit still wait for input; no unit is guessed from
the code or copied from another report. This field only fills a missing or
unrecognized unit; it cannot replace a recognized one. The amendment keeps
the original reading's report annotations.
Omit `code` to say the name is not a standard test. It needs the same
care-circle write grant as the file date; otherwise the reading is reported as
not found. The answer is `{"id", "code", "recoded", "outcomes"}`.

---

## File Deletion

### Endpoint

```http
POST /api/v1/data/delete-files
Content-Type: application/json
Authorization: Bearer <token>
```

### Request Body

```json
{
    "message_id": "message-uuid",
    "file_keys": ["uploads/xxx.pdf", "uploads/yyy.jpg"]
}
```

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| message_id | string | ✅ | Message ID |
| file_keys | string[] | ❌ | List of file keys to delete; if empty, deletes all files of the message and cancels the upload if it is still in flight |

`data.cancelled` is `true` when an upload still in flight was cancelled: its
files had no rows yet, so `deleted_files` is empty, and none will be filed.
A request that matches no file and no upload in flight answers `404`; it
answered success with nothing deleted, and the page dropped a row that the
upload filed minutes later.

### Response Example

```json
{
    "code": 0,
    "msg": "Successfully deleted 2 file(s)",
    "data": {
        "success": true,
        "message_id": "message-uuid",
        "deleted_files": [
            {
                "file_key": "uploads/xxx.pdf",
                "filename": "report.pdf",
                "type": "pdf",
                "status": "deleted"
            }
        ],
        "failed_deletions": [],
        "remaining_files_count": 0,
        "message_deleted": true
    }
}
```

### Cascade Deletion

When deleting files, the system automatically performs cascade deletion:

1. **Storage Deletion**: Delete file from object storage (S3/OSS)
2. **Database Update**: Mark the file's `th_files` row deleted (`is_del`)
3. **Derived Profile**: Invalidate the health profile of each record a deleted file was filed in
4. **Health Data Cleanup**: Erase the observations extracted from the file (`observations.erase`, cascading to their coding and day authority), under the owner of the record it was filed in
5. **Genetic Data Cleanup**: If genetic file, delete its `th_genotype_set` and cascading `th_genotype` rows, plus any unmigrated `th_series_data_genetic` rows

Steps 4 and 5 run in the background, every file on its own: one whose erase
fails is logged and does not stop the others.

A file deleted while its readings are being extracted keeps none of them.
Extraction checks that the file still exists before it writes and again
after, and erases what it wrote when the file went in between; a genotype
load does the same with the set it made.

---

## Reprocessing a File

```http
POST /api/v1/data/reprocess-file
Content-Type: application/json
Authorization: Bearer <token>

{"file_key": "web_uploads/xxx.pdf"}
```

Reads a filed document again from its stored object: the retry for a file
that failed, which could otherwise only be deleted and uploaded again. The
readings taken from it before are erased first, because extraction does not
overwrite: a reading with the same name, time, source and place in the
document is skipped, so a second read on top of the first would keep a wrong value and file a reading
whose date moved beside the old one. The row turns `processing` and the
outcome lands on it as an upload's does; a report date the person set stays.

It needs the care-circle write grant on the record the file was filed in; a
file the caller may not write answers `404`, as an absent one does. `409`:
the file is still being processed. `400`: a genotype file, which is loaded
once. `404` also when the stored object is gone.

---

## API Reference

### File Service Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| WS | `/ws/upload-health-report` | WebSocket file upload |
| POST | `/files/upload` | REST API file upload |
| POST | `/api/v1/data/delete-files` | Delete files, or cancel an upload in flight |
| POST | `/api/v1/data/reprocess-file` | Read a filed document again |
| GET | `/files/{file_path}` | Get file content (proxy access) |

### Authentication

All endpoints require a valid authentication token:

- **REST API**: Use `Authorization: Bearer <token>` header
- **WebSocket**: Pass via URL parameter `?token=<token>`

---

## Data Models

### FileUploadData

```typescript
interface FileUploadData {
    file_url: string;      // File access URL
    file_name: string;     // Original filename
    file_key: string;      // Storage key
    file_size: number;     // File size in bytes
    file_type: string;     // MIME type
    upload_time: string;   // Upload timestamp
}
```

### FileDeleteRequest

```typescript
interface FileDeleteRequest {
    message_id: string;        // Message ID
    file_keys?: string[];      // List of file keys to delete
}
```

### FileProcessingResult

```typescript
interface FileProcessingResult {
    success: boolean;
    message: string;
    type: string;              // File type: pdf, image, etc.
    filename: string;          // Original filename
    full_url: string;          // Full access URL
    file_key: string;          // Storage key
    file_abstract: string;     // File summary
    file_name: string;         // AI-generated file name
    raw?: string;              // Formatted markdown content from extracted data
}
```

---

## Error Handling

### WebSocket Error Messages

```json
{
    "type": "upload_error",
    "messageId": "message-id",
    "status": "failed",
    "message": "File type .xls not supported. Supported types: ..."
}
```

### REST API Error Response

```json
{
    "code": 1,
    "msg": "All 1 files failed to upload",
    "data": null
}
```

### Common Errors

| Error Type | Description | Solution |
|------------|-------------|----------|
| Invalid token | Token is invalid or expired | Obtain a new token |
| File type not supported | Unsupported file type | Use a supported file format |
| File is empty | File has no content | Check file content |
| Upload session not found | Upload session doesn't exist | Restart the upload |
| Permission denied | No permission for operation | Check user permissions |

### Timeout Handling

WebSocket connections receive a notification on timeout:

```json
{
    "type": "connection_timeout",
    "message": "Connection closed due to 5 minutes of inactivity",
    "idle_seconds": 300,
    "timeout_type": "idle",
    "active_uploads_count": 0
}
```

---

## Best Practices

### 1. Large File Uploads

- Use WebSocket upload with chunked transfer
- Recommended chunk size: 1MB
- Implement resumable upload mechanism

### 2. Batch Uploads

- Keep uploads to a handful of files and moderate total size. (These are
  recommendations for client behavior — the server does not currently enforce
  a per-upload file count or total-size ceiling, so a client that ignores
  them fails slowly rather than being rejected.)

### 3. Progress Monitoring

- Listen for `upload_progress` messages during WebSocket uploads
- Handle `file_progress` to display individual file progress

### 4. Error Handling

- Implement retry mechanism (recommended: max 3 retries)
- Capture and display user-friendly error messages

### 5. Connection Keep-alive

- Send ping every 30 seconds for WebSocket connections
- Handle pong response to confirm connection status

---

## Code Examples

### JavaScript WebSocket Upload

```javascript
class FileUploader {
    constructor(token) {
        this.token = token;
        this.ws = null;
    }

    connect() {
        return new Promise((resolve, reject) => {
            this.ws = new WebSocket(
                `ws://localhost:18060/ws/upload-health-report?token=${this.token}`
            );

            this.ws.onopen = () => {
                console.log('WebSocket connected');
                resolve();
            };

            this.ws.onmessage = (event) => {
                const data = JSON.parse(event.data);
                this.handleMessage(data);
            };

            this.ws.onerror = reject;
        });
    }

    async uploadFile(file, messageId, sessionId) {
        // 1. Send upload start message
        this.ws.send(JSON.stringify({
            type: 'upload_start',
            messageId,
            sessionId,
            files: [{
                filename: file.name,
                contentType: file.type,
                size: file.size
            }]
        }));

        // 2. Chunked upload
        const chunkSize = 1024 * 1024; // 1MB
        const totalChunks = Math.ceil(file.size / chunkSize);

        for (let i = 0; i < totalChunks; i++) {
            const start = i * chunkSize;
            const end = Math.min(start + chunkSize, file.size);
            const chunk = file.slice(start, end);
            const base64 = await this.readAsBase64(chunk);

            this.ws.send(JSON.stringify({
                type: 'upload_chunk',
                messageId,
                filename: file.name,
                chunk: base64,
                chunkIndex: i,
                totalChunks,
                contentType: file.type,
                fileSize: file.size
            }));
        }
    }

    readAsBase64(blob) {
        return new Promise((resolve) => {
            const reader = new FileReader();
            reader.onloadend = () => {
                const base64 = reader.result.split(',')[1];
                resolve(base64);
            };
            reader.readAsDataURL(blob);
        });
    }

    handleMessage(data) {
        switch (data.type) {
            case 'upload_progress':
                console.log(`Progress: ${data.progress}% - ${data.message}`);
                break;
            case 'upload_completed':
                console.log('Upload completed:', data.results);
                break;
            case 'upload_error':
                console.error('Upload error:', data.message);
                break;
        }
    }
}

// Usage
const uploader = new FileUploader('your-auth-token');
await uploader.connect();
await uploader.uploadFile(file, 'msg-123', 'session-456');
```

### Python REST API Upload

```python
import requests
from pathlib import Path

def upload_files(file_paths: list, token: str, folder: str = None) -> dict:
    """
    Upload files to the server.
    
    Args:
        file_paths: List of file paths to upload
        token: Authentication token
        folder: Custom folder prefix (optional)
    
    Returns:
        Upload result dictionary
    """
    url = "http://localhost:18060/files/upload"
    headers = {"Authorization": f"Bearer {token}"}
    
    files = []
    for file_path in file_paths:
        path = Path(file_path)
        files.append(('files', (path.name, open(path, 'rb'))))
    
    params = {}
    if folder:
        params['folder'] = folder
    
    try:
        response = requests.post(
            url,
            headers=headers,
            files=files,
            params=params
        )
        return response.json()
    finally:
        # Close file handles
        for _, file_tuple in files:
            file_tuple[1].close()


def delete_files(message_id: str, file_keys: list, token: str) -> dict:
    """
    Delete files from a message.
    
    Args:
        message_id: Message ID containing the files
        file_keys: List of file keys to delete
        token: Authentication token
    
    Returns:
        Deletion result dictionary
    """
    url = "http://localhost:18060/api/v1/data/delete-files"
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    
    payload = {
        "message_id": message_id,
        "file_keys": file_keys
    }
    
    response = requests.post(url, headers=headers, json=payload)
    return response.json()


# Usage examples
if __name__ == "__main__":
    TOKEN = "your-auth-token"
    
    # Upload files
    result = upload_files(
        file_paths=["./report.pdf", "./lab_results.jpg"],
        token=TOKEN,
        folder="health-reports"
    )
    print("Upload result:", result)
    
    # Delete files
    if result["code"] == 0:
        message_id = result["data"][0]["file_key"].split("/")[0]
        delete_result = delete_files(
            message_id=message_id,
            file_keys=[item["file_key"] for item in result["data"]],
            token=TOKEN
        )
        print("Delete result:", delete_result)
```

---
