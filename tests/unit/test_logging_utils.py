"""Unit tests for structured JSON logging and sensitive data redaction."""

from __future__ import annotations

import io
import json
import logging

import pytest

from common.logging_utils import JsonLogFormatter, StructuredLogger


@pytest.mark.unit
class TestStructuredLogging:
    def test_emits_structured_json_with_correlation_and_redacts_secrets(self) -> None:
        stream = io.StringIO()
        py_logger = logging.getLogger("test.redaction")
        py_logger.handlers.clear()
        py_logger.setLevel(logging.INFO)
        py_logger.propagate = False
        handler = logging.StreamHandler(stream)
        handler.setFormatter(JsonLogFormatter("api"))
        py_logger.addHandler(handler)

        log = StructuredLogger(py_logger).bind(
            request_id="req-1",
            correlation_id="corr-1",
            job_id="job-1",
            s3_object_key="uploads/u1/job-1/pic.jpg",
        )
        log.info(
            "Issued upload URL with Bearer secret-jwt-token and "
            "https://bucket.s3.amazonaws.com/k?X-Amz-Signature=deadbeef1234&X-Amz-Expires=300",
            processing_stage="CREATE_UPLOAD",
            status="PENDING_UPLOAD",
            processing_duration_ms=12,
            details={
                "upload_url": "https://secret-presigned-url",
                "authorization": "Bearer abc.def.ghi",
                "safe_count": 2,
            },
        )

        record = json.loads(stream.getvalue().strip())
        assert record["service"] == "api"
        assert record["request_id"] == "req-1"
        assert record["correlation_id"] == "corr-1"
        assert record["job_id"] == "job-1"
        assert record["s3_object_key"] == "uploads/u1/job-1/pic.jpg"
        assert record["processing_stage"] == "CREATE_UPLOAD"
        assert record["status"] == "PENDING_UPLOAD"
        assert record["processing_duration_ms"] == 12
        assert "secret-jwt-token" not in record["message"]
        assert "deadbeef1234" not in record["message"]
        assert record["details"]["upload_url"] == "[REDACTED]"
        assert record["details"]["authorization"] == "[REDACTED]"
        assert record["details"]["safe_count"] == 2
