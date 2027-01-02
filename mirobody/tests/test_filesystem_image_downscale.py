"""Tests for downscaling large images returned by PgFilesystemBackend.aread."""

from __future__ import annotations

import asyncio
import base64
import io
import random
from typing import Any

import pytest

pytest.importorskip("PIL")
pytest.importorskip("deepagents")

from PIL import Image

from mirobody.agent.filesystem.backend import (
    PgFilesystemBackend,
    _IMAGE_DOWNSCALE_THRESHOLD,
    _fit_multimodal_image,
)
from mirobody.kernel.infra.render import MAX_VISION_EDGE_PX


def _make_noisy_jpeg(width: int, height: int, quality: int = 95) -> bytes:
    """Build a JPEG reliably larger than _IMAGE_DOWNSCALE_THRESHOLD."""
    rng = random.Random(42)
    step = 4
    small_w = max(1, width // step)
    small_h = max(1, height // step)
    data = bytes(rng.getrandbits(8) for _ in range(small_w * small_h * 3))
    img = Image.frombytes("RGB", (small_w, small_h), data).resize(
        (width, height), Image.Resampling.BILINEAR
    )
    buf = io.BytesIO()
    img.save(buf, format="JPEG", quality=quality)
    return buf.getvalue()


class _FakeBackend(PgFilesystemBackend):
    def __init__(self, row: dict[str, Any], payload: bytes) -> None:
        super().__init__(user_id="u1", scope="uploads", supports_image=True)
        self._row = row
        self._payload = payload

    async def _fetch_row(self, file_path: str) -> dict[str, Any] | None:
        return self._row

    async def _get_from_storage(self, key: str) -> bytes | None:
        return self._payload


def test_large_jpeg_is_downscaled_and_keeps_format() -> None:
    raw = _make_noisy_jpeg(2400, 3200, quality=95)
    assert len(raw) > _IMAGE_DOWNSCALE_THRESHOLD

    out = _fit_multimodal_image(raw, ".jpeg")
    assert len(out) < len(raw)

    with Image.open(io.BytesIO(out)) as img:
        assert img.format == "JPEG"
        assert max(img.size) <= MAX_VISION_EDGE_PX


def test_small_image_is_returned_unchanged() -> None:
    buf = io.BytesIO()
    Image.new("RGB", (400, 300), (120, 180, 200)).save(buf, format="JPEG", quality=85)
    raw = buf.getvalue()
    assert len(raw) <= _IMAGE_DOWNSCALE_THRESHOLD

    assert _fit_multimodal_image(raw, ".jpg") is raw


def test_unsupported_ext_and_corrupt_bytes_fall_back() -> None:
    fake_large = b"not-a-real-image" * 30_000
    assert len(fake_large) > _IMAGE_DOWNSCALE_THRESHOLD

    assert _fit_multimodal_image(fake_large, ".gif") is fake_large
    assert _fit_multimodal_image(fake_large, ".jpeg") is fake_large


def test_aread_serves_downscaled_image_base64() -> None:
    raw = _make_noisy_jpeg(2400, 3200, quality=95)
    row = {
        "file_path": "/uploads/report.jpeg",
        "file_name": "report.jpeg",
        "encoding": "base64",
        "object_storage_key": "k1",
        "content": "",
        "created_at": "2026-12-01T00:00:00Z",
        "updated_at": "2026-12-01T00:00:00Z",
    }
    backend = _FakeBackend(row, raw)

    res = asyncio.run(backend.aread("/uploads/report.jpeg"))
    assert res.error is None
    decoded = base64.b64decode(res.file_data["content"])
    assert len(decoded) < len(raw)
    with Image.open(io.BytesIO(decoded)) as img:
        assert img.format == "JPEG"
        assert max(img.size) <= MAX_VISION_EDGE_PX
