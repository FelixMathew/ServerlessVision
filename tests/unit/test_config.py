"""Unit tests for AppConfig loading, integer bounds, and AWS error translation."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from common.config import AppConfig
from common.dynamodb_repo import JobRepository, deserialize_dynamo_value
from common.exceptions import RetryableProcessingError
from common.s3_service import S3MediaService
from common.sns_service import SnsNotificationService


@pytest.mark.unit
class TestAppConfigAndResilience:
    def test_from_env_parses_defaults_and_overrides(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("ENVIRONMENT", "staging")
        monkeypatch.setenv("MAX_FILE_SIZE_BYTES", "2097152")
        monkeypatch.setenv("PRESIGNED_UPLOAD_EXPIRY_SECONDS", "180")
        cfg = AppConfig.from_env()
        assert cfg.environment == "staging"
        assert cfg.max_file_size_bytes == 2097152
        assert cfg.presigned_upload_expiry_seconds == 180

    @pytest.mark.parametrize(
        ("env_var", "bad_val"),
        [
            ("MAX_FILE_SIZE_BYTES", "not-a-number"),
            ("MAX_FILE_SIZE_BYTES", "10"),
            ("PRESIGNED_UPLOAD_EXPIRY_SECONDS", "999999"),
        ],
    )
    def test_from_env_rejects_invalid_bounds(
        self, monkeypatch: pytest.MonkeyPatch, env_var: str, bad_val: str
    ) -> None:
        monkeypatch.setenv(env_var, bad_val)
        with pytest.raises(ValueError):
            AppConfig.from_env()

    def test_transient_aws_errors_translate_to_retryable(self) -> None:
        throttle_err = ClientError(
            {"Error": {"Code": "ProvisionedThroughputExceededException", "Message": "Slow down"}},
            "GetItem",
        )
        mock_ddb = MagicMock()
        mock_ddb.Table.return_value.get_item.side_effect = throttle_err
        repo = JobRepository("tbl", dynamodb_resource=mock_ddb)
        with pytest.raises(RetryableProcessingError):
            repo.get_job("job-1")

        s3_err = ClientError(
            {
                "Error": {"Code": "ServiceUnavailable", "Message": "Busy"},
                "ResponseMetadata": {"HTTPStatusCode": 503},
            },
            "HeadObject",
        )
        mock_s3 = MagicMock()
        mock_s3.head_object.side_effect = s3_err
        mock_s3.put_object.side_effect = s3_err
        s3_svc = S3MediaService(source_bucket="src", processed_bucket="dst", s3_client=mock_s3)
        with pytest.raises(RetryableProcessingError):
            s3_svc.read_source_object(key="k", max_bytes=100)
        with pytest.raises(RetryableProcessingError):
            s3_svc.upload_processed_object(key="k", data=b"x", content_type="image/png")

        sns_err = ClientError(
            {"Error": {"Code": "InternalError", "Message": "SNS busy"}},
            "Publish",
        )
        mock_sns = MagicMock()
        mock_sns.publish.side_effect = sns_err
        sns_svc = SnsNotificationService(
            topic_arn="arn:aws:sns:us-east-1:1:t",
            environment="test",
            sns_client=mock_sns,
        )
        with pytest.raises(RetryableProcessingError):
            sns_svc.notify_job_completed({"job_id": "j1", "user_id": "u1"})

        noop_sns = SnsNotificationService(topic_arn="", environment="test", sns_client=mock_sns)
        assert noop_sns.notify_job_completed({"job_id": "j1", "user_id": "u1"}) is None

    def test_deserialize_dynamo_decimal_handles_float_and_int(self) -> None:
        from decimal import Decimal

        parsed = deserialize_dynamo_value({"a": Decimal("42"), "b": [Decimal("3.14")]})
        assert parsed == {"a": 42, "b": [3.14]}
        assert isinstance(parsed["a"], int)
        assert isinstance(parsed["b"][0], float)
