"""Amazon S3 service helpers for presigned URLs and bounded media I/O."""

from __future__ import annotations

from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from common.exceptions import (
    MissingSourceObjectError,
    PermanentProcessingError,
    RetryableProcessingError,
)

_TRANSIENT_S3_CODES = frozenset(
    {"SlowDown", "ServiceUnavailable", "InternalError", "RequestTimeout", "500", "503"}
)


class S3MediaService:
    """Encapsulates presigned URL generation and bounded source/processed object access."""

    def __init__(
        self,
        *,
        source_bucket: str,
        processed_bucket: str,
        s3_client: Any = None,
        region_name: str | None = None,
    ) -> None:
        self.source_bucket = source_bucket
        self.processed_bucket = processed_bucket
        self._client = s3_client or boto3.client(
            "s3",
            region_name=region_name,
            config=Config(signature_version="s3v4"),
        )

    def generate_presigned_upload_url(
        self,
        *,
        key: str,
        content_type: str,
        expires_in: int,
    ) -> str:
        """Create a short-lived presigned PUT URL locked to bucket, key, and content type."""
        return self._client.generate_presigned_url(
            ClientMethod="put_object",
            Params={
                "Bucket": self.source_bucket,
                "Key": key,
                "ContentType": content_type,
            },
            ExpiresIn=expires_in,
            HttpMethod="PUT",
        )

    def generate_presigned_download_url(self, *, key: str, expires_in: int) -> str:
        """Create a short-lived presigned GET URL for a processed object."""
        return self._client.generate_presigned_url(
            ClientMethod="get_object",
            Params={
                "Bucket": self.processed_bucket,
                "Key": key,
            },
            ExpiresIn=expires_in,
            HttpMethod="GET",
        )

    def read_source_object(self, *, key: str, max_bytes: int) -> bytes:
        """Inspect object size via HeadObject then read bounded bytes from SourceBucket."""
        try:
            head = self._client.head_object(Bucket=self.source_bucket, Key=key)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if code in {"404", "NoSuchKey", "NotFound"} or status == 404:
                raise MissingSourceObjectError(
                    f"Source object {key!r} does not exist in bucket {self.source_bucket!r}."
                ) from exc
            if code in _TRANSIENT_S3_CODES or (isinstance(status, int) and status >= 500):
                raise RetryableProcessingError(f"Transient S3 HeadObject error: {code}") from exc
            raise RetryableProcessingError(f"S3 HeadObject failed: {code}") from exc

        reported_length = int(head.get("ContentLength", 0))
        if reported_length <= 0:
            raise PermanentProcessingError(
                "Uploaded object is empty (0 bytes).",
                code="EMPTY_FILE",
            )
        if reported_length > max_bytes:
            raise PermanentProcessingError(
                f"Uploaded object size {reported_length} bytes exceeds limit {max_bytes} bytes.",
                code="FILE_SIZE_EXCEEDED",
            )

        try:
            response = self._client.get_object(Bucket=self.source_bucket, Key=key)
            body = response["Body"]
            try:
                data = body.read(max_bytes + 1)
            finally:
                body.close()
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if code in {"404", "NoSuchKey", "NotFound"} or status == 404:
                raise MissingSourceObjectError(
                    f"Source object {key!r} disappeared before read."
                ) from exc
            raise RetryableProcessingError(f"Transient S3 GetObject error: {code}") from exc

        if not data:
            raise PermanentProcessingError("Uploaded object body is empty.", code="EMPTY_FILE")
        if len(data) > max_bytes:
            raise PermanentProcessingError(
                f"Uploaded object exceeds maximum allowed size {max_bytes} bytes.",
                code="FILE_SIZE_EXCEEDED",
            )
        return data

    def upload_processed_object(
        self,
        *,
        key: str,
        data: bytes,
        content_type: str,
    ) -> None:
        """Write a processed thumbnail/derivative into ProcessedBucket with AES256 SSE."""
        try:
            self._client.put_object(
                Bucket=self.processed_bucket,
                Key=key,
                Body=data,
                ContentType=content_type,
                ServerSideEncryption="AES256",
            )
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            raise RetryableProcessingError(
                f"Failed to write processed object {key!r}: {code}"
            ) from exc
