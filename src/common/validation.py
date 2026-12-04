"""Request, filename, S3 object key, and pagination cursor validation."""

from __future__ import annotations

import base64
import binascii
import json
import os
import re
import uuid
from dataclasses import dataclass
from typing import Any
from urllib.parse import unquote_plus

from common.config import (
    ALLOWED_CONTENT_TYPES,
    DEFAULT_THUMBNAIL_PRESETS,
    THUMBNAIL_PRESETS,
    AppConfig,
)
from common.exceptions import (
    FileSizeExceededError,
    InvalidObjectKeyError,
    UnsupportedMediaTypeError,
    ValidationError,
)

_SAFE_FILENAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SAFE_USER_ID_RE = re.compile(r"^[A-Za-z0-9._:@-]{1,128}$")
_ALLOWED_STATUS_FILTERS = frozenset(
    {"PENDING_UPLOAD", "PROCESSING", "PENDING_RETRY", "COMPLETED", "FAILED"}
)


@dataclass(frozen=True)
class UploadRequest:
    """Validated upload initialization request."""

    filename: str
    content_type: str
    file_size: int
    thumbnail_sizes: tuple[str, ...]


@dataclass(frozen=True)
class ParsedSourceKey:
    """Validated S3 object key decomposed into user, job, and filename parts."""

    bucket_key: str
    user_id: str
    job_id: str
    filename: str


def sanitize_filename(raw_filename: Any) -> str:
    """Validate and normalize a user-supplied filename against path traversal."""
    if not isinstance(raw_filename, str):
        raise ValidationError("filename must be a non-empty string.")

    candidate = raw_filename.strip()
    if not candidate:
        raise ValidationError("filename cannot be empty.")

    lowered = candidate.lower()
    if (
        "\x00" in candidate
        or "/" in candidate
        or "\\" in candidate
        or ".." in candidate
        or "%2f" in lowered
        or "%5c" in lowered
        or "%2e" in lowered
    ):
        raise ValidationError("filename contains invalid path characters.")

    if len(candidate) > 128 or not _SAFE_FILENAME_RE.match(candidate):
        raise ValidationError(
            "filename must start with an alphanumeric character and use only "
            "letters, numbers, '.', '_', and '-' (max 128 chars)."
        )

    _, ext = os.path.splitext(candidate)
    if not ext:
        raise ValidationError("filename must include a valid image file extension.")

    return candidate


def validate_upload_request(payload: Any, config: AppConfig) -> UploadRequest:
    """Validate POST /uploads JSON payload against security and size constraints."""
    if not isinstance(payload, dict):
        raise ValidationError("Request body must be a JSON object.")

    filename = sanitize_filename(payload.get("filename"))

    content_type_raw = payload.get("content_type")
    if not isinstance(content_type_raw, str) or not content_type_raw.strip():
        raise ValidationError("content_type is required.")
    content_type = content_type_raw.strip().lower()

    if content_type not in ALLOWED_CONTENT_TYPES:
        allowed = ", ".join(sorted(ALLOWED_CONTENT_TYPES))
        raise UnsupportedMediaTypeError(
            f"Unsupported content_type {content_type!r}. Supported types: {allowed}."
        )

    _, ext = os.path.splitext(filename.lower())
    if ext not in ALLOWED_CONTENT_TYPES[content_type]:
        raise ValidationError(
            f"File extension {ext!r} does not match declared content_type {content_type!r}."
        )

    file_size = payload.get("file_size")
    if isinstance(file_size, bool) or not isinstance(file_size, int):
        raise ValidationError("file_size must be an integer number of bytes.")
    if file_size <= 0:
        raise ValidationError("file_size must be greater than 0 bytes.")
    if file_size > config.max_file_size_bytes:
        raise FileSizeExceededError(
            f"file_size {file_size} exceeds maximum allowed {config.max_file_size_bytes} bytes."
        )

    options = payload.get("options") or {}
    if not isinstance(options, dict):
        raise ValidationError("options must be an object when provided.")

    requested_presets = options.get("thumbnail_sizes")
    if requested_presets is None:
        thumbnail_sizes = DEFAULT_THUMBNAIL_PRESETS
    else:
        if (
            not isinstance(requested_presets, list)
            or not requested_presets
            or not all(isinstance(item, str) for item in requested_presets)
        ):
            raise ValidationError(
                "options.thumbnail_sizes must be a non-empty list of preset names."
            )
        deduped: list[str] = []
        for preset in requested_presets:
            normalized = preset.strip()
            if normalized not in THUMBNAIL_PRESETS:
                valid = ", ".join(sorted(THUMBNAIL_PRESETS))
                raise ValidationError(
                    f"Unsupported thumbnail preset {preset!r}. Valid presets: {valid}."
                )
            if normalized not in deduped:
                deduped.append(normalized)
        thumbnail_sizes = tuple(deduped)

    return UploadRequest(
        filename=filename,
        content_type=content_type,
        file_size=file_size,
        thumbnail_sizes=thumbnail_sizes,
    )


def validate_job_id(job_id: Any) -> str:
    """Validate that job_id is a canonical UUID string."""
    if not isinstance(job_id, str) or not job_id.strip():
        raise ValidationError("job_id is required.")
    try:
        parsed = uuid.UUID(job_id.strip())
    except ValueError as exc:
        raise ValidationError("job_id must be a valid UUID.") from exc
    return str(parsed)


def validate_status_filter(status: str | None) -> str | None:
    """Validate optional status query parameter for GET /jobs."""
    if status is None or not status.strip():
        return None
    normalized = status.strip().upper()
    if normalized not in _ALLOWED_STATUS_FILTERS:
        allowed = ", ".join(sorted(_ALLOWED_STATUS_FILTERS))
        raise ValidationError(f"Invalid status filter {status!r}. Allowed values: {allowed}.")
    return normalized


def parse_limit(raw_limit: str | None, *, default: int = 20, maximum: int = 50) -> int:
    """Parse and bound pagination limit."""
    if raw_limit is None or raw_limit.strip() == "":
        return default
    try:
        limit = int(raw_limit)
    except ValueError as exc:
        raise ValidationError("limit must be an integer.") from exc
    if limit < 1 or limit > maximum:
        raise ValidationError(f"limit must be between 1 and {maximum}.")
    return limit


def parse_source_s3_key(raw_key: str) -> ParsedSourceKey:
    """Decode and strictly validate S3 key format: uploads/<user_id>/<job_id>/<filename>."""
    if not isinstance(raw_key, str) or not raw_key:
        raise InvalidObjectKeyError("S3 object key is missing.")

    decoded = unquote_plus(raw_key)
    if "\x00" in decoded or "\\" in decoded or ".." in decoded or decoded.startswith("/"):
        raise InvalidObjectKeyError("S3 object key contains unsafe path components.")

    parts = decoded.split("/")
    if len(parts) != 4 or parts[0] != "uploads":
        raise InvalidObjectKeyError(
            "S3 object key must follow uploads/<user_id>/<job_id>/<filename>."
        )

    _, user_id, raw_job_id, raw_filename = parts
    if not _SAFE_USER_ID_RE.match(user_id):
        raise InvalidObjectKeyError("S3 object key contains invalid user identifier.")

    try:
        job_id = str(uuid.UUID(raw_job_id))
    except ValueError as exc:
        raise InvalidObjectKeyError("S3 object key does not contain a valid job UUID.") from exc

    try:
        filename = sanitize_filename(raw_filename)
    except ValidationError as exc:
        raise InvalidObjectKeyError(f"S3 object key filename invalid: {exc.message}") from exc

    normalized_key = f"uploads/{user_id}/{job_id}/{filename}"
    return ParsedSourceKey(
        bucket_key=normalized_key,
        user_id=user_id,
        job_id=job_id,
        filename=filename,
    )


def encode_cursor(last_evaluated_key: dict[str, Any]) -> str:
    """Encode DynamoDB LastEvaluatedKey as an opaque URL-safe base64 cursor."""
    payload = json.dumps(last_evaluated_key, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def decode_cursor(token: str, *, expected_user_id: str) -> dict[str, str]:
    """Decode pagination cursor and verify partition ownership."""
    if not token or not isinstance(token, str):
        raise ValidationError("next_token cannot be empty.")

    padding = "=" * (-len(token) % 4)
    try:
        decoded_bytes = base64.urlsafe_b64decode(token + padding)
        parsed = json.loads(decoded_bytes.decode("utf-8"))
    except (binascii.Error, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValidationError("Invalid pagination token.") from exc

    if not isinstance(parsed, dict):
        raise ValidationError("Invalid pagination token structure.")

    required_keys = {"job_id", "user_id", "created_at"}
    if set(parsed.keys()) != required_keys or not all(
        isinstance(parsed[k], str) and parsed[k] for k in required_keys
    ):
        raise ValidationError("Malformed pagination token keys.")

    if parsed["user_id"] != expected_user_id:
        raise ValidationError("Pagination token does not belong to the authenticated user.")

    validate_job_id(parsed["job_id"])
    return {
        "job_id": parsed["job_id"],
        "user_id": parsed["user_id"],
        "created_at": parsed["created_at"],
    }
