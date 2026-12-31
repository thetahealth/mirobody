"""Finding the Health export inside an archive or directory by content.

An iPhone set to Chinese names the export `导出.xml`, not `export.xml`
(Discussion #233), so the lookup must not depend on the English name.
"""

import zipfile

import pytest

from mirobody.kernel.decoders import apple_export

from .test_apple_record_day import stored  # noqa: F401

HEALTH = b"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE HealthData [
<!ELEMENT HealthData (Record*)>
]>
<HealthData locale="zh_CN">
 <Record type="HKQuantityTypeIdentifierStepCount" sourceName="iPhone" unit="count"
  startDate="2026-10-01 08:00:00 +0800" endDate="2026-10-01 08:10:00 +0800" value="120"/>
</HealthData>
"""
CDA = b"""<?xml version="1.0" encoding="UTF-8"?>
<ClinicalDocument xmlns="urn:hl7-org:v3"/>
"""


def _kinds(path):
    return [kind for kind, _item in apple_export.iter_items(path)]


@pytest.mark.parametrize("name", ["export.xml", "导出.xml"])
def test_zip_export_is_found_by_content(tmp_path, name):
    archive = tmp_path / "export.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.writestr("apple_health_export/export_cda.xml", CDA)
        zf.writestr(f"apple_health_export/{name}", HEALTH)

    assert _kinds(archive) == ["HKQuantityTypeIdentifierStepCount"]


def test_zip_of_a_parent_folder_is_read(tmp_path):
    archive = tmp_path / "export.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.writestr("Downloads/apple_health_export/导出.xml", HEALTH)

    assert _kinds(archive) == ["HKQuantityTypeIdentifierStepCount"]


def test_zip_subfolders_of_a_nested_export_are_not_searched(tmp_path):
    archive = tmp_path / "export.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.writestr("Downloads/apple_health_export/workout-routes/route.xml", HEALTH)

    with pytest.raises(FileNotFoundError, match="no Apple Health export"):
        apple_export.open_export(archive)


def test_zip_export_at_the_top_is_read_before_a_nested_one(tmp_path):
    archive = tmp_path / "export.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.writestr("old/apple_health_export/导出.xml", HEALTH.replace(b"StepCount", b"HeartRate"))
        zf.writestr("apple_health_export/导出.xml", HEALTH)

    assert _kinds(archive) == ["HKQuantityTypeIdentifierStepCount"]


@pytest.mark.parametrize("name", ["export.xml", "导出.xml"])
def test_directory_export_is_found_by_content(tmp_path, name):
    folder = tmp_path / "apple_health_export"
    folder.mkdir()
    (folder / "export_cda.xml").write_bytes(CDA)
    (folder / name).write_bytes(HEALTH)

    assert _kinds(tmp_path) == ["HKQuantityTypeIdentifierStepCount"]


def test_zip_without_health_data_is_refused(tmp_path):
    archive = tmp_path / "export.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.writestr("apple_health_export/export_cda.xml", CDA)

    with pytest.raises(FileNotFoundError, match="no Apple Health export"):
        apple_export.open_export(archive)


def test_directory_without_health_data_is_refused(tmp_path):
    (tmp_path / "notes.xml").write_bytes(CDA)

    with pytest.raises(FileNotFoundError, match="no Apple Health export"):
        apple_export.open_export(tmp_path)


def test_import_into_refuses_an_unreadable_export_in_one_line(stored, tmp_path, monkeypatch):  # noqa: F811
    cli, batches, _ranges = stored
    export = tmp_path / "export.xml"
    export.write_bytes(HEALTH)

    def denied(path):
        raise PermissionError(13, "Permission denied", str(path))

    monkeypatch.setattr(apple_export, "open_export", denied)
    with pytest.raises(SystemExit) as stop:
        cli.main(["import", "apple", str(export), "--into", "1"])

    assert stop.value.code == f"mirobody import: [Errno 13] Permission denied: {str(export)!r}"
    assert batches == []
