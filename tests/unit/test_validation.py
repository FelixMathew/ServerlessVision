"""Unit tests for request, filename, S3 object key, and cursor validation."""

from __future__ import annotations

import uuid

import pytest

from common.config import AppConfig
from common.exceptions import (
    FileSizeExceededError,
    InvalidObjectKeyError,
    UnsupportedMediaTypeError,
    ValidationError,
)
from common.validation import (
    decode_cursor,
    encode_cursor,
    parse_limit,
    parse_source_s3_key,
    sanitize_filename,
    validate_job_id,
    validate_status_filter,
    validate_upload_request,
)


@pytest.mark.unit
class TestFilenameAndUploadValidation:
    def test_valid_jpeg_upload_request_defaults(self, test_config: AppConfig) -> None:
        req = validate_upload_request(
            {
                "filename": "Holiday_Photo-01.jpg",
                "content_type": "image/jpeg",
                "file_size": 102400,
            },
            test_config,
        )
        assert req.filename == "Holiday_Photo-01.jpg"
        assert req.content_type == "image/jpeg"
        assert req.file_size == 102400
        assert req.thumbnail_sizes == ("thumb_256", "medium_800")

    def test_custom_thumbnail_presets_deduplicated(self, test_config: AppConfig) -> None:
        req = validate_upload_request(
            {
                "filename": "avatar.png",
                "content_type": "image/png",
                "file_size": 2048,
                "options": {"thumbnail_sizes": ["thumb_256", "thumb_256"]},
            },
            test_config,
        )
        assert req.thumbnail_sizes == ("thumb_256",)

    @pytest.mark.parametrize(
        "bad_name",
        [
            "",
            "../secret.jpg",
            "folder/photo.jpg",
            "folder\\photo.jpg",
            "photo%2e%2e.jpg",
            "photo%2f.jpg",
            ".hidden.jpg",
            "no_extension",
            "bad\x00name.jpg",
            "a" * 130 + ".jpg",
            "space in name.jpg",
        ],
    )
    def test_sanitize_filename_blocks_traversal_and_unsafe_chars(self, bad_name: str) -> None:
        with pytest.raises(ValidationError):
            sanitize_filename(bad_name)

    def test_unsupported_content_type_rejected(self, test_config: AppConfig) -> None:
        with pytest.raises(UnsupportedMediaTypeError):
            validate_upload_request(
                {
                    "filename": "vector.svg",
                    "content_type": "image/svg+xml",
                    "file_size": 2048,
                },
                test_config,
            )

    def test_extension_mime_mismatch_rejected(self, test_config: AppConfig) -> None:
        with pytest.raises(ValidationError, match="does not match"):
            validate_upload_request(
                {
                    "filename": "spoofed.png",
                    "content_type": "image/jpeg",
                    "file_size": 2048,
                },
                test_config,
            )

    @pytest.mark.parametrize("bad_size", [0, -1, True, "1024"])
    def test_invalid_file_size_types_rejected(
        self, bad_size: object, test_config: AppConfig
    ) -> None:
        with pytest.raises(ValidationError):
            validate_upload_request(
                {
                    "filename": "photo.webp",
                    "content_type": "image/webp",
                    "file_size": bad_size,
                },
                test_config,
            )

    def test_oversized_file_rejected(self, test_config: AppConfig) -> None:
        with pytest.raises(FileSizeExceededError):
            validate_upload_request(
                {
                    "filename": "huge.jpg",
                    "content_type": "image/jpeg",
                    "file_size": test_config.max_file_size_bytes + 1,
                },
                test_config,
            )

    def test_invalid_thumbnail_preset_rejected(self, test_config: AppConfig) -> None:
        with pytest.raises(ValidationError, match="Unsupported thumbnail preset"):
            validate_upload_request(
                {
                    "filename": "pic.png",
                    "content_type": "image/png",
                    "file_size": 1024,
                    "options": {"thumbnail_sizes": ["ultra_8k"]},
                },
                test_config,
            )


@pytest.mark.unit
class TestS3KeyAndCursorValidation:
    def test_parse_source_s3_key_decodes_valid_key(self) -> None:
        job_id = str(uuid.uuid4())
        parsed = parse_source_s3_key(f"uploads/user-abc/{job_id}/my+photo.jpg".replace("+", "%2D"))
        assert parsed.user_id == "user-abc"
        assert parsed.job_id == job_id
        assert parsed.filename == "my-photo.jpg"
        assert parsed.bucket_key == f"uploads/user-abc/{job_id}/my-photo.jpg"

    @pytest.mark.parametrize(
        "bad_key",
        [
            "",
            "processed/user-1/123/thumb.jpg",
            "uploads/user-1/not-a-uuid/photo.jpg",
            f"uploads/user-1/{uuid.uuid4()}/../escape.jpg",
            f"/uploads/user-1/{uuid.uuid4()}/photo.jpg",
            f"uploads/user-1/{uuid.uuid4()}/extra/photo.jpg",
        ],
    )
    def test_parse_source_s3_key_rejects_malformed_keys(self, bad_key: str) -> None:
        with pytest.raises(InvalidObjectKeyError):
            parse_source_s3_key(bad_key)

    def test_cursor_round_trip_and_cross_user_rejection(self) -> None:
        job_id = str(uuid.uuid4())
        cursor = encode_cursor(
            {
                "job_id": job_id,
                "user_id": "owner-1",
                "created_at": "2026-12-04T06:00:00Z",
            }
        )
        decoded = decode_cursor(cursor, expected_user_id="owner-1")
        assert decoded["job_id"] == job_id

        with pytest.raises(ValidationError, match="does not belong"):
            decode_cursor(cursor, expected_user_id="attacker-2")

    def test_corrupted_cursor_rejected(self) -> None:
        with pytest.raises(ValidationError):
            decode_cursor("not-valid-base64!!!", expected_user_id="user-1")

    def test_job_id_limit_and_status_helpers(self) -> None:
        valid = str(uuid.uuid4())
        assert validate_job_id(valid) == valid
        with pytest.raises(ValidationError):
            validate_job_id("not-uuid")

        assert parse_limit(None) == 20
        assert parse_limit("10") == 10
        with pytest.raises(ValidationError):
            parse_limit("999")

        assert validate_status_filter("completed") == "COMPLETED"
        with pytest.raises(ValidationError):
            validate_status_filter("UNKNOWN_STATE")
