"""Unit tests for DynamoDB job repository, ownership, pagination, and state leases."""

from __future__ import annotations

import time
import uuid

import pytest

from common.dynamodb_repo import JobStatus
from common.exceptions import ForbiddenError, NotFoundError
from tests.conftest import AwsTestEnv


@pytest.mark.unit
class TestJobRepository:
    def test_create_get_and_ownership_enforcement(self, aws_env: AwsTestEnv) -> None:
        job_id = str(uuid.uuid4())
        created = aws_env.repo.create_job(
            job_id=job_id,
            user_id="alice",
            correlation_id="corr-1",
            source_bucket=aws_env.config.source_bucket_name,
            source_key=f"uploads/alice/{job_id}/pic.jpg",
            filename="pic.jpg",
            content_type="image/jpeg",
            expected_size_bytes=4096,
            thumbnail_sizes=("thumb_256", "medium_800"),
        )
        assert created["status"] == JobStatus.PENDING_UPLOAD

        owned = aws_env.repo.get_job_for_user(job_id, "alice")
        assert owned["job_id"] == job_id

        with pytest.raises(ForbiddenError):
            aws_env.repo.get_job_for_user(job_id, "bob")

        with pytest.raises(NotFoundError):
            aws_env.repo.get_job_for_user(str(uuid.uuid4()), "alice")

    def test_list_user_jobs_pagination_and_isolation(self, aws_env: AwsTestEnv) -> None:
        for idx in range(3):
            jid = str(uuid.uuid4())
            aws_env.repo.create_job(
                job_id=jid,
                user_id="alice",
                correlation_id=f"c-{idx}",
                source_bucket=aws_env.config.source_bucket_name,
                source_key=f"uploads/alice/{jid}/p{idx}.jpg",
                filename=f"p{idx}.jpg",
                content_type="image/jpeg",
                expected_size_bytes=1000 + idx,
                thumbnail_sizes=("thumb_256",),
            )
            time.sleep(0.002)

        bob_jid = str(uuid.uuid4())
        aws_env.repo.create_job(
            job_id=bob_jid,
            user_id="bob",
            correlation_id="c-bob",
            source_bucket=aws_env.config.source_bucket_name,
            source_key=f"uploads/bob/{bob_jid}/bob.jpg",
            filename="bob.jpg",
            content_type="image/jpeg",
            expected_size_bytes=2000,
            thumbnail_sizes=("thumb_256",),
        )

        page1, cursor = aws_env.repo.list_user_jobs(user_id="alice", limit=2)
        assert len(page1) == 2
        assert cursor is not None
        assert page1[0]["created_at"] >= page1[1]["created_at"]

        page2, cursor2 = aws_env.repo.list_user_jobs(
            user_id="alice", limit=2, next_token=cursor
        )
        assert len(page2) == 1
        assert cursor2 is None
        assert {item["job_id"] for item in page1 + page2}.isdisjoint({bob_jid})

    def test_conditional_lease_completion_and_notification_idempotency(
        self, aws_env: AwsTestEnv
    ) -> None:
        job_id = str(uuid.uuid4())
        aws_env.repo.create_job(
            job_id=job_id,
            user_id="alice",
            correlation_id="corr-lease",
            source_bucket=aws_env.config.source_bucket_name,
            source_key=f"uploads/alice/{job_id}/pic.jpg",
            filename="pic.jpg",
            content_type="image/jpeg",
            expected_size_bytes=2048,
            thumbnail_sizes=("thumb_256",),
        )

        now = int(time.time())
        acquired1, _ = aws_env.repo.acquire_processing_lease(
            job_id=job_id, now_epoch=now, lease_seconds=60, attempt_count=1
        )
        assert acquired1 is True

        # Active lease blocks concurrent worker
        acquired2, current = aws_env.repo.acquire_processing_lease(
            job_id=job_id, now_epoch=now + 10, lease_seconds=60, attempt_count=1
        )
        assert acquired2 is False
        assert current is not None and current["status"] == JobStatus.PROCESSING

        # Expired lease permits recovery
        acquired3, _ = aws_env.repo.acquire_processing_lease(
            job_id=job_id, now_epoch=now + 120, lease_seconds=60, attempt_count=2
        )
        assert acquired3 is True

        completed = aws_env.repo.mark_completed(
            job_id=job_id,
            metadata={"width": 100, "height": 100},
            outputs=[{"preset": "thumb_256", "key": "processed/alice/x/thumb_256.jpg"}],
            processing_duration_ms=42,
        )
        assert completed is not None
        assert completed["status"] == JobStatus.COMPLETED

        # At-most-once notification claim
        assert aws_env.repo.claim_notification_dispatch(job_id) is True
        assert aws_env.repo.claim_notification_dispatch(job_id) is False

        # Terminal COMPLETED state refuses re-acquisition
        acquired4, _ = aws_env.repo.acquire_processing_lease(
            job_id=job_id, now_epoch=now + 300, lease_seconds=60, attempt_count=1
        )
        assert acquired4 is False

    def test_transient_exhausted_allows_dlq_redrive_but_permanent_blocks(
        self, aws_env: AwsTestEnv
    ) -> None:
        jid_transient = str(uuid.uuid4())
        aws_env.repo.create_job(
            job_id=jid_transient,
            user_id="alice",
            correlation_id="c1",
            source_bucket=aws_env.config.source_bucket_name,
            source_key=f"uploads/alice/{jid_transient}/t.jpg",
            filename="t.jpg",
            content_type="image/jpeg",
            expected_size_bytes=1024,
            thumbnail_sizes=("thumb_256",),
        )
        aws_env.repo.mark_failed(
            job_id=jid_transient,
            error_code="ServiceUnavailable",
            error_category="TRANSIENT_EXHAUSTED",
            error_message="Downstream outage",
            attempt_count=3,
            processing_duration_ms=100,
        )
        reacquired, _ = aws_env.repo.acquire_processing_lease(
            job_id=jid_transient, now_epoch=int(time.time()), lease_seconds=60, attempt_count=1
        )
        assert reacquired is True

        jid_perm = str(uuid.uuid4())
        aws_env.repo.create_job(
            job_id=jid_perm,
            user_id="alice",
            correlation_id="c2",
            source_bucket=aws_env.config.source_bucket_name,
            source_key=f"uploads/alice/{jid_perm}/bad.jpg",
            filename="bad.jpg",
            content_type="image/jpeg",
            expected_size_bytes=1024,
            thumbnail_sizes=("thumb_256",),
        )
        aws_env.repo.mark_failed(
            job_id=jid_perm,
            error_code="CORRUPTED_IMAGE",
            error_category="PERMANENT",
            error_message="Bad bytes",
            attempt_count=1,
            processing_duration_ms=20,
        )
        blocked, _ = aws_env.repo.acquire_processing_lease(
            job_id=jid_perm, now_epoch=int(time.time()), lease_seconds=60, attempt_count=1
        )
        assert blocked is False
