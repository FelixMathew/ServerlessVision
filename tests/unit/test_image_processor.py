"""Unit tests for Pillow image validation, metadata extraction, and resizing."""

from __future__ import annotations

import io

import pytest
from PIL import Image

from common.exceptions import (
    ContentTypeMismatchError,
    CorruptedImageError,
    DecompressionBombError,
    PermanentProcessingError,
)
from services.image_processor import process_image_bytes
from tests.conftest import make_image_bytes


@pytest.mark.unit
class TestImageProcessor:
    def test_processes_jpeg_and_strips_gps_exif_from_outputs(self) -> None:
        raw = make_image_bytes(fmt="JPEG", size=(1600, 1200), with_exif=True)
        result = process_image_bytes(
            raw,
            expected_content_type="image/jpeg",
            thumbnail_sizes=("thumb_256", "medium_800"),
        )

        assert result.metadata["width"] == 1600
        assert result.metadata["height"] == 1200
        assert result.metadata["format"] == "JPEG"
        assert result.metadata["has_exif"] is True
        assert result.metadata["exif_summary"]["Make"] == "TestCam"
        assert "GPSInfo" not in result.metadata["exif_summary"]
        assert len(result.metadata["sha256"]) == 64

        assert len(result.thumbnails) == 2
        thumb, medium = result.thumbnails
        assert thumb.preset == "thumb_256"
        assert thumb.width == 256
        assert thumb.height == 192
        assert medium.preset == "medium_800"
        assert medium.width == 800
        assert medium.height == 600

        # Verify output thumbnail contains no raw EXIF GPS payload
        with Image.open(io.BytesIO(thumb.data)) as out_img:
            assert len(out_img.getexif()) == 0

    def test_processes_rgba_png_and_webp(self) -> None:
        png_bytes = make_image_bytes(
            fmt="PNG", size=(500, 250), mode="RGBA", color=(255, 0, 0, 128)
        )
        png_res = process_image_bytes(png_bytes, expected_content_type="image/png")
        assert png_res.metadata["format"] == "PNG"
        assert png_res.thumbnails[0].width == 256
        assert png_res.thumbnails[0].height == 128

        webp_bytes = make_image_bytes(fmt="WEBP", size=(400, 400))
        webp_res = process_image_bytes(webp_bytes, expected_content_type="image/webp")
        assert webp_res.metadata["format"] == "WEBP"
        assert webp_res.thumbnails[0].filename == "thumb_256.webp"

    def test_rejects_corrupted_or_non_image_payload(self) -> None:
        with pytest.raises(CorruptedImageError):
            process_image_bytes(b"#!/bin/sh\necho not an image", expected_content_type="image/jpeg")

        valid_jpeg = make_image_bytes(fmt="JPEG", size=(300, 300))
        truncated = valid_jpeg[: len(valid_jpeg) // 3]
        with pytest.raises(CorruptedImageError):
            process_image_bytes(truncated, expected_content_type="image/jpeg")

    def test_rejects_mime_spoofing(self) -> None:
        png_bytes = make_image_bytes(fmt="PNG", size=(200, 200))
        with pytest.raises(ContentTypeMismatchError):
            process_image_bytes(png_bytes, expected_content_type="image/jpeg")

    def test_rejects_disallowed_image_format_like_gif(self) -> None:
        gif_bytes = make_image_bytes(fmt="GIF", size=(100, 100), mode="RGB")
        with pytest.raises(PermanentProcessingError, match="Unsupported"):
            process_image_bytes(gif_bytes)

    def test_blocks_decompression_bomb(self) -> None:
        large_img = make_image_bytes(fmt="PNG", size=(1200, 1200))
        with pytest.raises(DecompressionBombError):
            process_image_bytes(
                large_img,
                expected_content_type="image/png",
                max_image_pixels=500_000,
            )
