"""Unit tests for SQS media processor handler, retries, idempotency, and DLQ behavior."""

from __future__ import annotations

import json
import uuid
from unittest.mock import patch

import pytest

from common.dynamodb_repo import JobStatus
from common.exceptions import RetryableProcessingError
from handlers.api import handle_api_request
from handlers.processor import handle_sqs_event
from tests.conftest import (
    AwsTestEnv,
    make_apigw_event,
    make_image_bytes,
    make_sqs_s3_event,
    read_published_sns_messages,
)


def _create_upload_job(
    aws_env: AwsTestEnv, *, filename: str = "photo.jpg", content_type: str = "image/jpeg"
) -> tuple[str, str]:
    resp = handle_api_request(
        make_apigw_event(
            method="POST",
            path="/uploads",
            user_id="user-proc",
            headers={"X-Correlation-Id": "corr-end2end"},
            body={
                "filename": filename,
                "content_type": content_type,
                "file_size": 100_000,
            },
        ),
        config=aws_env.config,
        repo=aws_env.repo,
        s3_service=aws_env.s3_service,
    )
    body = json.loads(resp["body"])
    return body["job_id"], body["upload"]["s3_key"]


@pytest.mark.unit
class TestProcessorHandler:
    def test_end_to_end_successful_processing_and_idempotency(
        self, aws_env: AwsTestEnv
    ) -> None:
        job_id, s3_key = _create_upload_job(aws_env)
        jpeg_bytes = make_image_bytes(fmt="JPEG", size=(1024, 768), with_exif=True)
        aws_env.s3_client.put_object(
            Bucket=aws_env.config.source_bucket_name,
            Key=s3_key,
            Body=jpeg_bytes,
            ContentType="image/jpeg",
        )

        sqs_event = make_sqs_s3_event(
            bucket=aws_env.config.source_bucket_name,
            key=s3_key,
            message_id="msg-success-1",
        )
        result = handle_sqs_event(
            sqs_event,
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
            sns_service=aws_env.sns_service,
        )
        assert result == {"batchItemFailures": []}

        job = aws_env.repo.get_job(job_id)
        assert job is not None
        assert job["status"] == JobStatus.COMPLETED
        assert job["correlation_id"] == "corr-end2end"
        assert job["metadata"]["width"] == 1024
        assert job["metadata"]["height"] == 768
        assert len(job["outputs"]) == 2
        assert job["notification_sent"] is True

        # Verify thumbnails actually landed in ProcessedBucket
        for out in job["outputs"]:
            head = aws_env.s3_client.head_object(
                Bucket=aws_env.config.processed_bucket_name,
                Key=out["key"],
            )
            assert head["ContentLength"] == out["size_bytes"]

        # Verify exactly 1 SNS completion alert emitted
        sns_msgs = read_published_sns_messages(aws_env)
        assert len(sns_msgs) == 1
        assert sns_msgs[0]["ParsedMessage"]["event_type"] == "JOB_COMPLETED"
        assert sns_msgs[0]["ParsedMessage"]["correlation_id"] == "corr-end2end"

        # Replay duplicate S3/SQS event -> must skip cleanly without duplicate SNS
        dup_result = handle_sqs_event(
            make_sqs_s3_event(
                bucket=aws_env.config.source_bucket_name,
                key=s3_key,
                message_id="msg-dup-2",
            ),
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
            sns_service=aws_env.sns_service,
        )
        assert dup_result == {"batchItemFailures": []}
        assert read_published_sns_messages(aws_env) == []

    def test_corrupted_image_marks_permanent_failure_notifies_and_skips_dlq(
        self, aws_env: AwsTestEnv
    ) -> None:
        job_id, s3_key = _create_upload_job(aws_env)
        aws_env.s3_client.put_object(
            Bucket=aws_env.config.source_bucket_name,
            Key=s3_key,
            Body=b"malicious-non-image-payload",
            ContentType="image/jpeg",
        )

        result = handle_sqs_event(
            make_sqs_s3_event(
                bucket=aws_env.config.source_bucket_name,
                key=s3_key,
                message_id="msg-corrupt",
            ),
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
            sns_service=aws_env.sns_service,
        )
        # Permanent content failure acked cleanly so it doesn't poison-loop into DLQ
        assert result == {"batchItemFailures": []}

        job = aws_env.repo.get_job(job_id)
        assert job is not None
        assert job["status"] == JobStatus.FAILED
        assert job["error_category"] == "PERMANENT"
        assert job["error_code"] == "CORRUPTED_IMAGE"

        sns_msgs = read_published_sns_messages(aws_env)
        assert len(sns_msgs) == 1
        assert sns_msgs[0]["ParsedMessage"]["event_type"] == "JOB_FAILED"
        assert sns_msgs[0]["ParsedMessage"]["error_code"] == "CORRUPTED_IMAGE"

        # Duplicate corrupted delivery does not send duplicate SNS
        handle_sqs_event(
            make_sqs_s3_event(
                bucket=aws_env.config.source_bucket_name,
                key=s3_key,
                message_id="msg-corrupt-dup",
            ),
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
            sns_service=aws_env.sns_service,
        )
        assert read_published_sns_messages(aws_env) == []

    def test_transient_retry_exhaustion_sends_dlq_failure_and_allows_redrive(
        self, aws_env: AwsTestEnv
    ) -> None:
        job_id, s3_key = _create_upload_job(aws_env)
        valid_jpeg = make_image_bytes(fmt="JPEG", size=(640, 480))
        aws_env.s3_client.put_object(
            Bucket=aws_env.config.source_bucket_name,
            Key=s3_key,
            Body=valid_jpeg,
            ContentType="image/jpeg",
        )

        # Attempt 1 transient failure: should mark PENDING_RETRY, return batch failure, no SNS yet
        with patch.object(
            aws_env.s3_service,
            "upload_processed_object",
            side_effect=RetryableProcessingError("Simulated S3 503"),
        ):
            res1 = handle_sqs_event(
                make_sqs_s3_event(
                    bucket=aws_env.config.source_bucket_name,
                    key=s3_key,
                    message_id="msg-retry-1",
                    receive_count=1,
                ),
                config=aws_env.config,
                repo=aws_env.repo,
                s3_service=aws_env.s3_service,
                sns_service=aws_env.sns_service,
            )
            assert res1 == {"batchItemFailures": [{"itemIdentifier": "msg-retry-1"}]}
            job_after_1 = aws_env.repo.get_job(job_id)
            assert job_after_1 is not None
            assert job_after_1["status"] == JobStatus.PENDING_RETRY
            assert read_published_sns_messages(aws_env) == []

            # Attempt 3 (max_receive_count=3) still failing: marks FAILED (TRANSIENT_EXHAUSTED),
            # emits failure SNS alert once, and returns failure so SQS routes message to DLQ
            res3 = handle_sqs_event(
                make_sqs_s3_event(
                    bucket=aws_env.config.source_bucket_name,
                    key=s3_key,
                    message_id="msg-retry-1",
                    receive_count=3,
                ),
                config=aws_env.config,
                repo=aws_env.repo,
                s3_service=aws_env.s3_service,
                sns_service=aws_env.sns_service,
            )
            assert res3 == {"batchItemFailures": [{"itemIdentifier": "msg-retry-1"}]}

        job_after_3 = aws_env.repo.get_job(job_id)
        assert job_after_3 is not None
        assert job_after_3["status"] == JobStatus.FAILED
        assert job_after_3["error_category"] == "TRANSIENT_EXHAUSTED"

        alerts = read_published_sns_messages(aws_env)
        assert len(alerts) == 1
        assert alerts[0]["ParsedMessage"]["event_type"] == "JOB_FAILED"
        assert alerts[0]["ParsedMessage"]["error_category"] == "TRANSIENT_EXHAUSTED"

        # Operator redrives DLQ message after outage resolves -> succeeds cleanly!
        redrive_res = handle_sqs_event(
            make_sqs_s3_event(
                bucket=aws_env.config.source_bucket_name,
                key=s3_key,
                message_id="msg-redriven",
                receive_count=1,
            ),
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
            sns_service=aws_env.sns_service,
        )
        assert redrive_res == {"batchItemFailures": []}
        recovered = aws_env.repo.get_job(job_id)
        assert recovered is not None
        assert recovered["status"] == JobStatus.COMPLETED

    def test_ignores_s3_test_event_and_handles_partial_batch_failures(
        self, aws_env: AwsTestEnv
    ) -> None:
        job_ok, key_ok = _create_upload_job(aws_env, filename="ok.png", content_type="image/png")
        aws_env.s3_client.put_object(
            Bucket=aws_env.config.source_bucket_name,
            Key=key_ok,
            Body=make_image_bytes(fmt="PNG", size=(500, 500)),
            ContentType="image/png",
        )

        job_retry, key_retry = _create_upload_job(
            aws_env, filename="retry.png", content_type="image/png"
        )
        aws_env.s3_client.put_object(
            Bucket=aws_env.config.source_bucket_name,
            Key=key_retry,
            Body=make_image_bytes(fmt="PNG", size=(500, 500)),
            ContentType="image/png",
        )

        # Simulate active lease already held on job_retry to trigger selective batch failure
        aws_env.repo.acquire_processing_lease(
            job_id=job_retry,
            now_epoch=9_999_999_999,
            lease_seconds=120,
            attempt_count=1,
        )

        batch_event = {
            "Records": [
                {
                    "messageId": "msg-test-event",
                    "attributes": {"ApproximateReceiveCount": "1"},
                    "body": json.dumps({"Event": "s3:TestEvent"}),
                },
                {
                    "messageId": "msg-malformed",
                    "attributes": {"ApproximateReceiveCount": "1"},
                    "body": "{not-json",
                },
                *make_sqs_s3_event(
                    bucket=aws_env.config.source_bucket_name,
                    key=key_ok,
                    message_id="msg-ok",
                )["Records"],
                *make_sqs_s3_event(
                    bucket=aws_env.config.source_bucket_name,
                    key=key_retry,
                    message_id="msg-busy",
                )["Records"],
                {
                    "messageId": "msg-bad-key",
                    "attributes": {"ApproximateReceiveCount": "1"},
                    "body": json.dumps(
                        {
                            "Records": [
                                {
                                    "eventName": "ObjectCreated:Put",
                                    "s3": {
                                        "bucket": {"name": aws_env.config.source_bucket_name},
                                        "object": {"key": f"uploads/x/{uuid.uuid4()}/../bad.png"},
                                    },
                                }
                            ]
                        }
                    ),
                },
            ]
        }

        res = handle_sqs_event(
            batch_event,
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
            sns_service=aws_env.sns_service,
        )
        assert res == {"batchItemFailures": [{"itemIdentifier": "msg-busy"}]}
        completed_ok = aws_env.repo.get_job(job_ok)
        assert completed_ok is not None and completed_ok["status"] == JobStatus.COMPLETED
