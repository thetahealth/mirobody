"""The type word the Files page shows for each upload.

A plain-text note (`收缩压 118 mmHg`) was listed as GENETIC: the listing called
every text/plain row "genetic", though a genotype export is recognised by the
scene it is filed under and a note is filed as a report.

The listing is reached through `mirobody.collect.files`, whose package import
loads the app config (`dotenv` and the rest of the ``[app]`` extra), so a
minimal install skips this module.
"""

import pytest

pytest.importorskip("fastapi")

from mirobody.collect.files.services.drive_listing import _convert_mime_to_file_type  # noqa: E402


@pytest.mark.parametrize("mime,scene,expected", [
    ("text/plain", "report", "text"),
    ("text/plain; charset=utf-8", "", "text"),
    ("text/markdown", "report", "text"),
    ("text/plain", "genetic", "genetic"),
    ("application/zip", "genetic", "genetic"),
    ("text/csv", "report", "csv"),
    ("application/pdf", "report", "pdf"),
    ("image/jpeg", "report", "image"),
    ("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "report", "excel"),
    ("application/octet-stream", "report", "unknown"),
    ("", "report", "unknown"),
])
def test_files_page_type(mime, scene, expected):
    assert _convert_mime_to_file_type(mime, scene) == expected
