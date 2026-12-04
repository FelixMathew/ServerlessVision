"""Unit tests for S3 presigned URL generation and bounded object I/O."""

from __future__ import annotations

from urllib.parse import parse_qs, urlparse

import pytest

from common.exceptions import MissingSourceObjectError, PermanentProcessingError
from tests.conftest import AwsTestEnv


@pytest.mark.unit
class TestS3MediaService:
    def test_presigned_upload_url_locks_bucket_key_and_short_ttl(self, aws_env: AwsTestEnv) -> None:
        key = "uploads/user-1/11111111-1111-4111-8111-111111111111/photo.jpg"
        url = aws_env.s3_service.generate_presigned_upload_url(
            key=key,
            content_type="image/jpeg",
            expires_in=300,
        )
        parsed = urlparse(url)
        query = parse_qs(parsed.query)
        assert aws_env.config.source_bucket_name in parsed.netloc or parsed.path.startswith(
            f"/{aws_env.config.source_bucket_name}/"
        )
        assert key in parsed.path
        assert query.get("X-Amz-Expires") == ["300"]

    def test_presigned_download_url_targets_processed_bucket(self, aws_env: AwsTestEnv) -> None:
        key = "processed/user-1/11111111-1111-4111-8111-111111111111/thumb_256.jpg"
        url = aws_env.s3_service.generate_presigned_download_url(key=key, expires_in=900)
        parsed = urlparse(url)
        query = parse_qs(parsed.query)
        assert key in parsed.path
        assert query.get("X-Amz-Expires") == ["900"]

    def test_read_source_object_validates_existence_and_size_bounds(
        self, aws_env: AwsTestEnv
    ) -> None:
        with pytest.raises(MissingSourceObjectError):
            aws_env.s3_service.read_source_object(
                key="uploads/user-1/missing/photo.jpg", max_bytes=1024
            )

        empty_key = "uploads/user-1/empty/photo.jpg"
        aws_env.s3_client.put_object(
            Bucket=aws_env.config.source_bucket_name, Key=empty_key, Body=b""
        )
        with pytest.raises(PermanentProcessingError, match="empty"):
            aws_env.s3_service.read_source_object(key=empty_key, max_bytes=1024)

        big_key = "uploads/user-1/big/photo.jpg"
        aws_env.s3_client.put_object(
            Bucket=aws_env.config.source_bucket_name, Key=big_key, Body=b"x" * 2048
        )
        with pytest.raises(PermanentProcessingError, match="exceeds limit"):
            aws_env.s3_service.read_source_object(key=big_key, max_bytes=1024)

    def test_upload_processed_object_sets_aes256_and_content_type(
        self, aws_env: AwsTestEnv
    ) -> None:
        key = "processed/user-1/job-1/thumb_256.png"
        aws_env.s3_service.upload_processed_object(
            key=key, data=b"png-bytes", content_type="image/png"
        )
        head = aws_env.s3_client.head_object(
            Bucket=aws_env.config.processed_bucket_name, Key=key
        )
        assert head["ContentType"] == "image/png"
        assert head.get("ServerSideEncryption") == "AES256"
