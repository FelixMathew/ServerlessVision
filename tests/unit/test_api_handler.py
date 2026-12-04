"""Unit tests for the API Gateway Lambda handler."""

from __future__ import annotations

import base64
import io
import json
import logging
import uuid

import pytest

from common.dynamodb_repo import JobStatus
from common.logging_utils import JsonLogFormatter, StructuredLogger
from handlers.api import handle_api_request
from tests.conftest import AwsTestEnv, make_apigw_event


@pytest.mark.unit
class TestApiHandler:
    def test_post_uploads_creates_job_and_returns_presigned_url_without_logging_it(
        self, aws_env: AwsTestEnv
    ) -> None:
        log_stream = io.StringIO()
        py_logger = logging.getLogger("test.api.create")
        py_logger.handlers.clear()
        py_logger.setLevel(logging.INFO)
        py_logger.propagate = False
        h = logging.StreamHandler(log_stream)
        h.setFormatter(JsonLogFormatter("api"))
        py_logger.addHandler(h)

        event = make_apigw_event(
            method="POST",
            path="/uploads",
            user_id="cognito-user-1",
            headers={"X-Correlation-Id": "trace-001"},
            body={
                "filename": "sunset.jpg",
                "content_type": "image/jpeg",
                "file_size": 204800,
            },
        )
        resp = handle_api_request(
            event,
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
            logger=StructuredLogger(py_logger),
        )

        assert resp["statusCode"] == 201
        assert resp["headers"]["Access-Control-Allow-Origin"] == aws_env.config.allowed_origin
        assert resp["headers"]["Access-Control-Allow-Origin"] != "*"
        assert resp["headers"]["X-Correlation-Id"] == "trace-001"

        body = json.loads(resp["body"])
        assert body["status"] == JobStatus.PENDING_UPLOAD
        assert body["correlation_id"] == "trace-001"
        assert body["upload"]["method"] == "PUT"
        assert body["upload"]["expires_in"] == 300
        assert body["upload"]["headers"] == {"Content-Type": "image/jpeg"}
        assert body["upload"]["s3_key"].startswith("uploads/cognito-user-1/")

        stored = aws_env.repo.get_job(body["job_id"])
        assert stored is not None
        assert stored["user_id"] == "cognito-user-1"

        # Ensure presigned URL signature is never emitted to CloudWatch logs
        logs_text = log_stream.getvalue()
        assert body["job_id"] in logs_text
        assert "X-Amz-Signature" not in logs_text

    def test_unauthenticated_request_returns_401(self, aws_env: AwsTestEnv) -> None:
        event = make_apigw_event(method="GET", path="/jobs", user_id=None)
        resp = handle_api_request(
            event,
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
        )
        assert resp["statusCode"] == 401
        body = json.loads(resp["body"])
        assert body["error"]["code"] == "UNAUTHORIZED"

    def test_get_job_enforces_ownership_and_attaches_download_urls(
        self, aws_env: AwsTestEnv
    ) -> None:
        job_id = str(uuid.uuid4())
        aws_env.repo.create_job(
            job_id=job_id,
            user_id="owner-user",
            correlation_id="corr-owner",
            source_bucket=aws_env.config.source_bucket_name,
            source_key=f"uploads/owner-user/{job_id}/avatar.png",
            filename="avatar.png",
            content_type="image/png",
            expected_size_bytes=5000,
            thumbnail_sizes=("thumb_256",),
        )
        aws_env.repo.acquire_processing_lease(
            job_id=job_id, now_epoch=100, lease_seconds=60, attempt_count=1
        )
        aws_env.repo.mark_completed(
            job_id=job_id,
            metadata={"width": 400, "height": 400, "format": "PNG"},
            outputs=[
                {
                    "preset": "thumb_256",
                    "bucket": aws_env.config.processed_bucket_name,
                    "key": f"processed/owner-user/{job_id}/thumb_256.png",
                    "content_type": "image/png",
                    "width": 256,
                    "height": 256,
                    "size_bytes": 1200,
                }
            ],
            processing_duration_ms=35,
        )

        # Different user receives 403 Forbidden
        other_resp = handle_api_request(
            make_apigw_event(
                method="GET",
                path=f"/jobs/{job_id}",
                user_id="other-user",
                path_params={"job_id": job_id},
            ),
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
        )
        assert other_resp["statusCode"] == 403
        assert json.loads(other_resp["body"])["error"]["code"] == "FORBIDDEN"

        # Owner receives 200 OK with presigned download URL
        owner_resp = handle_api_request(
            make_apigw_event(
                method="GET",
                path=f"/jobs/{job_id}",
                user_id="owner-user",
                path_params={"job_id": job_id},
            ),
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
        )
        assert owner_resp["statusCode"] == 200
        owner_body = json.loads(owner_resp["body"])
        assert owner_body["status"] == JobStatus.COMPLETED
        assert owner_body["outputs"][0]["download_url"].startswith("https://")
        assert owner_body["outputs"][0]["download_expires_in"] == 900

    def test_list_jobs_pagination_and_validation_errors(self, aws_env: AwsTestEnv) -> None:
        for i in range(3):
            create_ev = make_apigw_event(
                method="POST",
                path="/uploads",
                user_id="user-list",
                body={
                    "filename": f"img_{i}.webp",
                    "content_type": "image/webp",
                    "file_size": 4096,
                },
            )
            handle_api_request(
                create_ev,
                config=aws_env.config,
                repo=aws_env.repo,
                s3_service=aws_env.s3_service,
            )

        page1_resp = handle_api_request(
            make_apigw_event(
                method="GET",
                path="/jobs",
                user_id="user-list",
                query_params={"limit": "2"},
            ),
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
        )
        assert page1_resp["statusCode"] == 200
        page1 = json.loads(page1_resp["body"])
        assert page1["count"] == 2
        assert page1["next_token"] is not None

        page2_resp = handle_api_request(
            make_apigw_event(
                method="GET",
                path="/jobs",
                user_id="user-list",
                query_params={"limit": "2", "next_token": page1["next_token"]},
            ),
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
        )
        assert page2_resp["statusCode"] == 200
        page2 = json.loads(page2_resp["body"])
        assert page2["count"] == 1
        assert page2["next_token"] is None

    def test_base64_body_options_and_error_responses(self, aws_env: AwsTestEnv) -> None:
        payload_bytes = json.dumps(
            {
                "filename": "encoded.png",
                "content_type": "image/png",
                "file_size": 1024,
            }
        ).encode("utf-8")
        b64_event = make_apigw_event(
            method="POST",
            path="/uploads",
            user_id="user-b64",
            body=base64.b64encode(payload_bytes).decode("ascii"),
        )
        b64_event["isBase64Encoded"] = True
        resp = handle_api_request(
            b64_event,
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
        )
        assert resp["statusCode"] == 201

        opt_resp = handle_api_request(
            make_apigw_event(method="OPTIONS", path="/uploads", user_id=None),
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
        )
        assert opt_resp["statusCode"] == 204

        not_found_resp = handle_api_request(
            make_apigw_event(method="GET", path="/unknown", user_id="user-b64"),
            config=aws_env.config,
            repo=aws_env.repo,
            s3_service=aws_env.s3_service,
        )
        assert not_found_resp["statusCode"] == 404
