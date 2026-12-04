"""End-to-end live AWS integration tests.

These tests are skipped unless RUN_AWS_INTEGRATION_TESTS=true and real stack
configuration environment variables (API_BASE_URL, COGNITO_CLIENT_ID,
COGNITO_TEST_USERNAME, COGNITO_TEST_PASSWORD) are provided.
"""

from __future__ import annotations

import os
import time

import boto3
import pytest
import requests

from tests.conftest import is_integration_enabled, make_image_bytes


@pytest.mark.integration
@pytest.mark.skipif(
    not is_integration_enabled(),
    reason="Live AWS integration tests require RUN_AWS_INTEGRATION_TESTS=true",
)
def test_live_deployed_pipeline_end_to_end() -> None:
    """Exercise Cognito auth -> POST /uploads -> S3 PUT -> SQS/Lambda -> GET /jobs/{id}."""
    api_base = os.environ["API_BASE_URL"].rstrip("/")
    client_id = os.environ["COGNITO_CLIENT_ID"]
    username = os.environ["COGNITO_TEST_USERNAME"]
    password = os.environ["COGNITO_TEST_PASSWORD"]
    region = os.getenv("AWS_REGION", "us-east-1")

    cognito = boto3.client("cognito-idp", region_name=region)
    auth = cognito.initiate_auth(
        ClientId=client_id,
        AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": username, "PASSWORD": password},
    )
    id_token = auth["AuthenticationResult"]["IdToken"]
    headers = {"Authorization": f"Bearer {id_token}"}

    payload_bytes = make_image_bytes(fmt="JPEG", size=(1000, 800))
    create_resp = requests.post(
        f"{api_base}/uploads",
        headers=headers,
        json={
            "filename": "integration_sample.jpg",
            "content_type": "image/jpeg",
            "file_size": len(payload_bytes),
        },
        timeout=15,
    )
    assert create_resp.status_code == 201, create_resp.text
    job_info = create_resp.json()
    job_id = job_info["job_id"]

    put_resp = requests.put(
        job_info["upload"]["url"],
        headers=job_info["upload"]["headers"],
        data=payload_bytes,
        timeout=30,
    )
    assert put_resp.status_code in (200, 204), put_resp.text

    deadline = time.time() + 45
    final_job: dict = {}
    while time.time() < deadline:
        get_resp = requests.get(f"{api_base}/jobs/{job_id}", headers=headers, timeout=15)
        assert get_resp.status_code == 200
        final_job = get_resp.json()
        if final_job["status"] in ("COMPLETED", "FAILED"):
            break
        time.sleep(2)

    assert final_job.get("status") == "COMPLETED", final_job
    assert len(final_job.get("outputs", [])) == 2
