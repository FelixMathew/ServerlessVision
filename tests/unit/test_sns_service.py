"""Unit tests for SNS notification payloads, attributes, and secret exclusion."""

from __future__ import annotations

import pytest

from tests.conftest import AwsTestEnv, read_published_sns_messages


@pytest.mark.unit
class TestSnsNotificationService:
    def test_publishes_completion_and_failure_notifications_without_urls(
        self, aws_env: AwsTestEnv
    ) -> None:
        aws_env.sns_service.notify_job_completed(
            {
                "job_id": "job-111",
                "user_id": "user-1",
                "correlation_id": "corr-1",
                "source_key": "uploads/user-1/job-111/photo.jpg",
                "completed_at": "2026-12-04T06:00:00Z",
                "processing_duration_ms": 145,
                "metadata": {"width": 800, "height": 600, "format": "JPEG"},
                "outputs": [
                    {
                        "preset": "thumb_256",
                        "key": "processed/user-1/job-111/thumb_256.jpg",
                    }
                ],
            }
        )
        aws_env.sns_service.notify_job_failed(
            {
                "job_id": "job-222",
                "user_id": "user-1",
                "correlation_id": "corr-2",
                "source_key": "uploads/user-1/job-222/bad.jpg",
                "failed_at": "2026-12-04T06:01:00Z",
                "attempt_count": 1,
                "error_code": "CORRUPTED_IMAGE",
                "error_category": "PERMANENT",
                "error_message": "Invalid header",
            }
        )

        published = read_published_sns_messages(aws_env)
        assert len(published) == 2

        comp = published[0]
        assert comp["MessageAttributes"]["event_type"]["Value"] == "JOB_COMPLETED"
        assert comp["MessageAttributes"]["status"]["Value"] == "COMPLETED"
        assert comp["ParsedMessage"]["job_id"] == "job-111"
        assert "X-Amz-Signature" not in comp["Message"]

        fail = published[1]
        assert fail["MessageAttributes"]["event_type"]["Value"] == "JOB_FAILED"
        assert fail["MessageAttributes"]["status"]["Value"] == "FAILED"
        assert fail["ParsedMessage"]["error_code"] == "CORRUPTED_IMAGE"
