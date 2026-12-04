"""Shared pytest fixtures, moto AWS environments, and sample media builders."""

from __future__ import annotations

import io
import json
import os
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import boto3
import pytest
from botocore.config import Config
from moto import mock_aws
from PIL import ExifTags, Image

from common.config import AppConfig
from common.dynamodb_repo import JobRepository
from common.s3_service import S3MediaService
from common.sns_service import SnsNotificationService


@dataclass
class AwsTestEnv:
    """Container holding mocked AWS resources and configured service wrappers."""

    config: AppConfig
    s3_client: Any
    dynamodb_resource: Any
    sns_client: Any
    sqs_client: Any
    dlq_check_queue_url: str
    repo: JobRepository
    s3_service: S3MediaService
    sns_service: SnsNotificationService


def make_image_bytes(
    *,
    fmt: str = "JPEG",
    size: tuple[int, int] = (1200, 900),
    mode: str = "RGB",
    color: tuple[int, ...] = (40, 120, 200),
    with_exif: bool = False,
) -> bytes:
    """Create valid in-memory image bytes for tests."""
    img = Image.new(mode, size, color)
    buf = io.BytesIO()
    save_kwargs: dict[str, Any] = {"format": fmt}
    if with_exif and fmt == "JPEG":
        exif = img.getexif()
        exif[0x010F] = "TestCam"  # Make
        exif[0x0110] = "ModelX"   # Model
        gps_ifd = exif.get_ifd(ExifTags.IFD.GPSInfo)
        gps_ifd[1] = "N"
        gps_ifd[2] = (37.0, 0.0, 0.0)
        save_kwargs["exif"] = exif.tobytes()
    img.save(buf, **save_kwargs)
    return buf.getvalue()


def make_apigw_event(
    *,
    method: str,
    path: str,
    user_id: str | None = "user-123",
    body: dict[str, Any] | str | None = None,
    query_params: dict[str, str] | None = None,
    path_params: dict[str, str] | None = None,
    headers: dict[str, str] | None = None,
    request_id: str = "req-abc-123",
) -> dict[str, Any]:
    """Construct an API Gateway HTTP API v2 event with optional Cognito JWT claims."""
    authorizer: dict[str, Any] = {}
    if user_id is not None:
        authorizer = {"jwt": {"claims": {"sub": user_id, "email": "user@example.com"}}}

    serialized_body: str | None = json.dumps(body) if isinstance(body, dict) else body

    return {
        "version": "2.0",
        "rawPath": path,
        "headers": headers or {},
        "queryStringParameters": query_params,
        "pathParameters": path_params,
        "requestContext": {
            "requestId": request_id,
            "authorizer": authorizer,
            "http": {"method": method, "path": path},
        },
        "body": serialized_body,
        "isBase64Encoded": False,
    }


def make_sqs_s3_event(
    *,
    bucket: str,
    key: str,
    message_id: str = "msg-001",
    receive_count: int = 1,
    event_name: str = "ObjectCreated:Put",
) -> dict[str, Any]:
    """Construct an SQS event wrapping an S3 ObjectCreated notification."""
    s3_payload = {
        "Records": [
            {
                "eventVersion": "2.1",
                "eventSource": "aws:s3",
                "eventName": event_name,
                "s3": {
                    "bucket": {"name": bucket},
                    "object": {"key": key},
                },
            }
        ]
    }
    return {
        "Records": [
            {
                "messageId": message_id,
                "attributes": {"ApproximateReceiveCount": str(receive_count)},
                "body": json.dumps(s3_payload),
            }
        ]
    }


@pytest.fixture
def test_config() -> AppConfig:
    """Provide deterministic configuration for unit tests."""
    return AppConfig(
        environment="test",
        aws_region="us-east-1",
        jobs_table_name="sv-test-jobs",
        source_bucket_name="sv-test-source",
        processed_bucket_name="sv-test-processed",
        notifications_topic_arn="arn:aws:sns:us-east-1:123456789012:sv-test-notifications",
        allowed_origin="https://app.serverlessvision.example.com",
        presigned_upload_expiry_seconds=300,
        presigned_download_expiry_seconds=900,
        max_file_size_bytes=5 * 1024 * 1024,
        max_image_pixels=2_000_000,
        max_receive_count=3,
        processing_lease_seconds=120,
        log_level="INFO",
    )


@pytest.fixture
def aws_env(test_config: AppConfig, monkeypatch: pytest.MonkeyPatch) -> Iterator[AwsTestEnv]:
    """Spin up mocked S3, DynamoDB, SNS, and SQS resources via moto."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_REGION", "us-east-1")

    with mock_aws():
        s3_client = boto3.client(
            "s3",
            region_name="us-east-1",
            config=Config(signature_version="s3v4"),
        )
        s3_client.create_bucket(Bucket=test_config.source_bucket_name)
        s3_client.create_bucket(Bucket=test_config.processed_bucket_name)

        dynamodb = boto3.resource("dynamodb", region_name="us-east-1")
        dynamodb.create_table(
            TableName=test_config.jobs_table_name,
            BillingMode="PAY_PER_REQUEST",
            AttributeDefinitions=[
                {"AttributeName": "job_id", "AttributeType": "S"},
                {"AttributeName": "user_id", "AttributeType": "S"},
                {"AttributeName": "created_at", "AttributeType": "S"},
            ],
            KeySchema=[{"AttributeName": "job_id", "KeyType": "HASH"}],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "UserJobsIndex",
                    "KeySchema": [
                        {"AttributeName": "user_id", "KeyType": "HASH"},
                        {"AttributeName": "created_at", "KeyType": "RANGE"},
                    ],
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
        )

        sns_client = boto3.client("sns", region_name="us-east-1")
        topic_arn = sns_client.create_topic(Name="sv-test-notifications")["TopicArn"]

        # Wire an SQS subscriber to SNS so tests can assert published notifications
        sqs_client = boto3.client("sqs", region_name="us-east-1")
        sub_queue_url = sqs_client.create_queue(QueueName="sns-capture")["QueueUrl"]
        sub_queue_arn = sqs_client.get_queue_attributes(
            QueueUrl=sub_queue_url, AttributeNames=["QueueArn"]
        )["Attributes"]["QueueArn"]
        sns_client.subscribe(TopicArn=topic_arn, Protocol="sqs", Endpoint=sub_queue_arn)

        cfg = AppConfig(
            **{**test_config.__dict__, "notifications_topic_arn": topic_arn}
        )
        repo = JobRepository(cfg.jobs_table_name, dynamodb_resource=dynamodb)
        s3_service = S3MediaService(
            source_bucket=cfg.source_bucket_name,
            processed_bucket=cfg.processed_bucket_name,
            s3_client=s3_client,
            region_name=cfg.aws_region,
        )
        sns_service = SnsNotificationService(
            topic_arn=topic_arn,
            environment=cfg.environment,
            sns_client=sns_client,
        )

        yield AwsTestEnv(
            config=cfg,
            s3_client=s3_client,
            dynamodb_resource=dynamodb,
            sns_client=sns_client,
            sqs_client=sqs_client,
            dlq_check_queue_url=sub_queue_url,
            repo=repo,
            s3_service=s3_service,
            sns_service=sns_service,
        )


def read_published_sns_messages(aws_env: AwsTestEnv) -> list[dict[str, Any]]:
    """Drain and parse SNS messages captured in the test subscriber SQS queue."""
    messages: list[dict[str, Any]] = []
    while True:
        resp = aws_env.sqs_client.receive_message(
            QueueUrl=aws_env.dlq_check_queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
        )
        batch = resp.get("Messages", [])
        if not batch:
            break
        for raw in batch:
            envelope = json.loads(raw["Body"])
            envelope["ParsedMessage"] = json.loads(envelope["Message"])
            messages.append(envelope)
            aws_env.sqs_client.delete_message(
                QueueUrl=aws_env.dlq_check_queue_url,
                ReceiptHandle=raw["ReceiptHandle"],
            )
    return messages


def is_integration_enabled() -> bool:
    """Return True only when explicit opt-in flag is set for live AWS tests."""
    return os.getenv("RUN_AWS_INTEGRATION_TESTS", "").lower() == "true"
