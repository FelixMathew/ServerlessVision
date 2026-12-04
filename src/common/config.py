"""Application configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass

ALLOWED_CONTENT_TYPES: dict[str, tuple[str, ...]] = {
    "image/jpeg": (".jpg", ".jpeg"),
    "image/png": (".png",),
    "image/webp": (".webp",),
}

PILLOW_FORMAT_TO_CONTENT_TYPE: dict[str, str] = {
    "JPEG": "image/jpeg",
    "PNG": "image/png",
    "WEBP": "image/webp",
}

CONTENT_TYPE_TO_EXTENSION: dict[str, str] = {
    "image/jpeg": "jpg",
    "image/png": "png",
    "image/webp": "webp",
}

THUMBNAIL_PRESETS: dict[str, tuple[int, int]] = {
    "thumb_256": (256, 256),
    "medium_800": (800, 800),
}

DEFAULT_THUMBNAIL_PRESETS: tuple[str, ...] = ("thumb_256", "medium_800")


def _get_int_env(name: str, default: int, *, minimum: int = 1, maximum: int | None = None) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"Environment variable {name} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ValueError(f"Environment variable {name} must be >= {minimum}, got {value}")
    if maximum is not None and value > maximum:
        raise ValueError(f"Environment variable {name} must be <= {maximum}, got {value}")
    return value


@dataclass(frozen=True)
class AppConfig:
    """Immutable runtime configuration for API and processor Lambda handlers."""

    environment: str
    aws_region: str
    jobs_table_name: str
    source_bucket_name: str
    processed_bucket_name: str
    notifications_topic_arn: str
    allowed_origin: str
    presigned_upload_expiry_seconds: int
    presigned_download_expiry_seconds: int
    max_file_size_bytes: int
    max_image_pixels: int
    max_receive_count: int
    processing_lease_seconds: int
    log_level: str

    @classmethod
    def from_env(cls) -> AppConfig:
        """Build configuration from environment variables with safe defaults."""
        aws_region_default = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
        return cls(
            environment=os.getenv("ENVIRONMENT", "dev").strip(),
            aws_region=os.getenv("AWS_REGION", aws_region_default).strip(),
            jobs_table_name=os.getenv("JOBS_TABLE_NAME", "serverlessvision-dev-jobs").strip(),
            source_bucket_name=os.getenv("SOURCE_BUCKET_NAME", "").strip(),
            processed_bucket_name=os.getenv("PROCESSED_BUCKET_NAME", "").strip(),
            notifications_topic_arn=os.getenv("NOTIFICATIONS_TOPIC_ARN", "").strip(),
            allowed_origin=os.getenv(
                "ALLOWED_ORIGIN", "https://app.serverlessvision.example.com"
            ).strip(),
            presigned_upload_expiry_seconds=_get_int_env(
                "PRESIGNED_UPLOAD_EXPIRY_SECONDS", 300, minimum=60, maximum=900
            ),
            presigned_download_expiry_seconds=_get_int_env(
                "PRESIGNED_DOWNLOAD_EXPIRY_SECONDS", 900, minimum=60, maximum=3600
            ),
            max_file_size_bytes=_get_int_env(
                "MAX_FILE_SIZE_BYTES", 10 * 1024 * 1024, minimum=1024, maximum=50 * 1024 * 1024
            ),
            max_image_pixels=_get_int_env(
                "MAX_IMAGE_PIXELS", 25_000_000, minimum=10_000, maximum=100_000_000
            ),
            max_receive_count=_get_int_env("MAX_RECEIVE_COUNT", 3, minimum=1, maximum=10),
            processing_lease_seconds=_get_int_env(
                "PROCESSING_LEASE_SECONDS", 120, minimum=30, maximum=900
            ),
            log_level=os.getenv("LOG_LEVEL", "INFO").upper().strip(),
        )
