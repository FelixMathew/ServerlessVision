"""Pillow-based image validation, metadata extraction, and thumbnail generation."""

from __future__ import annotations

import hashlib
import io
import warnings
from dataclasses import dataclass
from typing import Any

from PIL import ExifTags, Image, ImageOps, UnidentifiedImageError

from common.config import (
    CONTENT_TYPE_TO_EXTENSION,
    DEFAULT_THUMBNAIL_PRESETS,
    PILLOW_FORMAT_TO_CONTENT_TYPE,
    THUMBNAIL_PRESETS,
)
from common.exceptions import (
    ContentTypeMismatchError,
    CorruptedImageError,
    DecompressionBombError,
    PermanentProcessingError,
)

_SAFE_EXIF_TAGS = frozenset(
    {"Make", "Model", "Software", "DateTimeOriginal", "Orientation", "LensModel"}
)


@dataclass(frozen=True)
class ThumbnailArtifact:
    """In-memory resized derivative ready for S3 upload."""

    preset: str
    filename: str
    content_type: str
    width: int
    height: int
    size_bytes: int
    data: bytes


@dataclass(frozen=True)
class ProcessedImageResult:
    """Extracted safe metadata and generated thumbnail artifacts."""

    metadata: dict[str, Any]
    thumbnails: tuple[ThumbnailArtifact, ...]


def _extract_safe_exif(img: Image.Image) -> tuple[bool, dict[str, str]]:
    """Extract non-sensitive camera metadata while stripping GPS and MakerNote."""
    try:
        raw_exif = img.getexif()
    except Exception:
        return False, {}

    if not raw_exif:
        return False, {}

    summary: dict[str, str] = {}
    for tag_id, value in raw_exif.items():
        tag_name = ExifTags.TAGS.get(tag_id, str(tag_id))
        if tag_name not in _SAFE_EXIF_TAGS:
            continue
        cleaned = str(value).replace("\x00", "").strip()
        if cleaned:
            summary[tag_name] = cleaned[:128]
    return True, summary


def _prepare_for_save(image: Image.Image, target_format: str) -> Image.Image:
    """Normalize color mode before encoding thumbnails."""
    if target_format == "JPEG":
        if image.mode in ("RGBA", "LA") or (image.mode == "P" and "transparency" in image.info):
            rgba = image.convert("RGBA")
            background = Image.new("RGB", rgba.size, (255, 255, 255))
            background.paste(rgba, mask=rgba.split()[3])
            return background
        if image.mode != "RGB":
            return image.convert("RGB")
    elif target_format == "WEBP" and image.mode not in ("RGB", "RGBA"):
        return image.convert("RGBA" if "A" in image.mode else "RGB")
    elif target_format == "PNG" and image.mode == "CMYK":
        return image.convert("RGB")
    return image


def process_image_bytes(
    raw_bytes: bytes,
    *,
    expected_content_type: str | None = None,
    thumbnail_sizes: tuple[str, ...] = DEFAULT_THUMBNAIL_PRESETS,
    max_image_pixels: int = 25_000_000,
) -> ProcessedImageResult:
    """Validate actual image bytes, extract metadata, and build thumbnails."""
    if not raw_bytes:
        raise CorruptedImageError("Image payload is empty.")

    previous_limit = Image.MAX_IMAGE_PIXELS
    Image.MAX_IMAGE_PIXELS = max_image_pixels
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", Image.DecompressionBombWarning)

            # Pass 1: header & structural verification
            try:
                with Image.open(io.BytesIO(raw_bytes)) as probe:
                    detected_format = (probe.format or "").upper()
                    if detected_format not in PILLOW_FORMAT_TO_CONTENT_TYPE:
                        fmt_label = detected_format or "UNKNOWN"
                        raise PermanentProcessingError(
                            f"Unsupported or disallowed image format: {fmt_label}.",
                            code="UNSUPPORTED_MEDIA_TYPE",
                        )
                    detected_content_type = PILLOW_FORMAT_TO_CONTENT_TYPE[detected_format]
                    if expected_content_type and detected_content_type != expected_content_type:
                        raise ContentTypeMismatchError(
                            f"Image content is {detected_content_type}, "
                            f"expected {expected_content_type}."
                        )
                    probe.verify()
            except (Image.DecompressionBombError, Image.DecompressionBombWarning) as exc:
                raise DecompressionBombError(
                    f"Image exceeds safe pixel ceiling ({max_image_pixels} pixels)."
                ) from exc
            except PermanentProcessingError:
                raise
            except (UnidentifiedImageError, OSError, ValueError, SyntaxError) as exc:
                raise CorruptedImageError(f"Uploaded file is not a valid image: {exc}") from exc

            # Pass 2: full pixel decode + orientation normalization + thumbnailing
            try:
                with Image.open(io.BytesIO(raw_bytes)) as img:
                    img.load()
                    has_exif, exif_summary = _extract_safe_exif(img)
                    normalized = ImageOps.exif_transpose(img)
                    width, height = normalized.size
                    mode = normalized.mode

                    artifacts: list[ThumbnailArtifact] = []
                    ext = CONTENT_TYPE_TO_EXTENSION[detected_content_type]
                    for preset in thumbnail_sizes:
                        if preset not in THUMBNAIL_PRESETS:
                            continue
                        max_w, max_h = THUMBNAIL_PRESETS[preset]
                        thumb = normalized.copy()
                        thumb.thumbnail((max_w, max_h), Image.Resampling.LANCZOS)
                        encoded_img = _prepare_for_save(thumb, detected_format)

                        buf = io.BytesIO()
                        save_kwargs: dict[str, Any] = {"format": detected_format}
                        if detected_format in ("JPEG", "WEBP"):
                            save_kwargs["quality"] = 85
                            save_kwargs["optimize"] = True
                        elif detected_format == "PNG":
                            save_kwargs["optimize"] = True
                        encoded_img.save(buf, **save_kwargs)
                        thumb_bytes = buf.getvalue()

                        artifacts.append(
                            ThumbnailArtifact(
                                preset=preset,
                                filename=f"{preset}.{ext}",
                                content_type=detected_content_type,
                                width=encoded_img.width,
                                height=encoded_img.height,
                                size_bytes=len(thumb_bytes),
                                data=thumb_bytes,
                            )
                        )
            except (Image.DecompressionBombError, Image.DecompressionBombWarning) as exc:
                raise DecompressionBombError(
                    f"Image exceeds safe pixel ceiling ({max_image_pixels} pixels)."
                ) from exc
            except PermanentProcessingError:
                raise
            except (UnidentifiedImageError, OSError, ValueError, EOFError) as exc:
                raise CorruptedImageError(
                    f"Image pixel data is corrupted or truncated: {exc}"
                ) from exc
    finally:
        Image.MAX_IMAGE_PIXELS = previous_limit

    metadata: dict[str, Any] = {
        "width": width,
        "height": height,
        "format": detected_format,
        "content_type": detected_content_type,
        "mode": mode,
        "file_size_bytes": len(raw_bytes),
        "sha256": hashlib.sha256(raw_bytes).hexdigest(),
        "has_exif": has_exif,
        "exif_summary": exif_summary,
    }
    return ProcessedImageResult(metadata=metadata, thumbnails=tuple(artifacts))
