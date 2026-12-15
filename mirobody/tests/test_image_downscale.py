"""Tests for JPEG DCT subsampling and bounded decode concurrency in image prep."""

from __future__ import annotations

import io
import threading
import time

import pytest

pytest.importorskip("PIL")

from PIL import Image

from mirobody.documents import extract
from mirobody.kernel.infra import render


def _make_image_bytes(size: tuple[int, int], *, fmt: str = "JPEG", mode: str = "RGB", color=(120, 160, 200)) -> bytes:
    buf = io.BytesIO()
    img = Image.new(mode, size, color)
    img.save(buf, format=fmt)
    return buf.getvalue()


def test_draft_for_edge_subsamples_large_jpeg_before_full_decode():
    raw = _make_image_bytes((6048, 8064), fmt="JPEG")
    with Image.open(io.BytesIO(raw)) as img:
        assert img.size == (6048, 8064)
        render.draft_for_edge(img, render.MAX_VISION_EDGE_PX)
        # 6048x8064 -> target 1152x1536 -> 1/4 DCT scale = 1512x2016
        assert img.size == (1512, 2016)
        assert img.size[0] >= 1152 and img.size[1] >= 1536


def test_draft_for_edge_handles_tall_screenshot_without_undersampling():
    raw = _make_image_bytes((1170, 8000), fmt="JPEG")
    with Image.open(io.BytesIO(raw)) as img:
        render.draft_for_edge(img, render.MAX_VISION_EDGE_PX)
        # target is (224, 1536) -> 1/4 DCT scale = (293, 2000), never below target
        assert img.size[0] >= 224 and img.size[1] >= 1536
        assert img.size[1] < 8000


def test_fit_image_preserves_original_dimensions_and_fits_max_edge():
    raw = _make_image_bytes((4800, 6400), fmt="JPEG")
    fitted, cost = render.fit_image(raw, max_edge=1536)
    assert "error" not in cost
    assert cost["original_dimensions"] == (4800, 6400)
    assert cost["optimized_dimensions"] == (1152, 1536)
    with Image.open(io.BytesIO(fitted)) as out:
        assert out.size == (1152, 1536)
        assert out.format == "JPEG"


def test_fit_image_preserves_grayscale_jpeg_and_flattens_rgba_png():
    gray_raw = _make_image_bytes((3200, 2400), fmt="JPEG", mode="L", color=180)
    gray_out, cost = render.fit_image(gray_raw, max_edge=800)
    assert "error" not in cost
    with Image.open(io.BytesIO(gray_out)) as out:
        assert out.size == (800, 600)
        assert out.mode == "L"

    rgba_raw = _make_image_bytes((2000, 1000), fmt="PNG", mode="RGBA", color=(0, 0, 0, 0))
    rgba_out, cost = render.fit_image(rgba_raw, max_edge=800)
    assert "error" not in cost
    with Image.open(io.BytesIO(rgba_out)) as out:
        assert out.size == (800, 400)
        # Fully transparent pixel must composite onto white, not black.
        r, g, b = out.getpixel((10, 10))
        assert (r, g, b) == (255, 255, 255)


def test_downscale_image_uses_draft_and_caps_long_edge():
    raw = _make_image_bytes((4800, 6400), fmt="JPEG")
    out_bytes, mime = extract.downscale_image(raw, "image/jpeg", max_bytes=1024, max_edge=1600)
    assert mime == "image/jpeg"
    with Image.open(io.BytesIO(out_bytes)) as out:
        assert max(out.size) == 1600
        assert out.size == (1200, 1600)


def test_concurrent_image_decodes_are_bounded_to_decode_pool(monkeypatch):
    raw = _make_image_bytes((2000, 1600), fmt="JPEG")
    active = 0
    peak = 0
    worker_threads: set[int] = set()
    guard = threading.Lock()
    real_flatten = render.flatten

    def slow_flatten(img):
        nonlocal active, peak
        with guard:
            active += 1
            peak = max(peak, active)
            worker_threads.add(threading.get_ident())
        try:
            time.sleep(0.05)
            return real_flatten(img)
        finally:
            with guard:
                active -= 1

    monkeypatch.setattr(render, "flatten", slow_flatten)

    errors: list[Exception] = []

    def worker(idx: int):
        try:
            if idx % 2 == 0:
                render.fit_image(raw, max_edge=800)
            else:
                extract.downscale_image(raw, "image/jpeg", max_bytes=1024, max_edge=800)
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors
    assert peak <= render.IMAGE_DECODE_CONCURRENCY
    assert len(worker_threads) <= render.IMAGE_DECODE_CONCURRENCY


def test_run_image_decode_is_reentrant():
    result = render.run_image_decode(lambda: render.run_image_decode(lambda: "ok"))
    assert result == "ok"
