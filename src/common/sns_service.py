"""Amazon SNS notification publisher for job completion and permanent failure."""

from __future__ import annotations

import json
from typing import Any

import boto3
from botocore.exceptions import ClientError

from common.exceptions import RetryableProcessingError


class SnsNotificationService:
    """Publishes structured, non-sensitive job lifecycle events to SNS."""

    def __init__(self, *, topic_arn: str, environment: str, sns_client: Any = None) -> None:
        self._topic_arn = topic_arn
        self._environment = environment
        self._client = sns_client or boto3.client("sns")

    def _publish(
        self,
        *,
        event_type: str,
        status: str,
        subject: str,
        payload: dict[str, Any],
    ) -> str | None:
        if not self._topic_arn:
            return None
        try:
            response = self._client.publish(
                TopicArn=self._topic_arn,
                Subject=subject[:100],
                Message=json.dumps(payload, default=str, separators=(",", ":")),
                MessageAttributes={
                    "event_type": {"DataType": "String", "StringValue": event_type},
                    "status": {"DataType": "String", "StringValue": status},
                    "environment": {"DataType": "String", "StringValue": self._environment},
                },
            )
            return response.get("MessageId")
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "Unknown")
            raise RetryableProcessingError(f"Transient SNS publish failure: {code}") from exc

    def notify_job_completed(self, job: dict[str, Any]) -> str | None:
        """Publish completion event without including presigned URLs or PII."""
        job_id = job["job_id"]
        payload = {
            "event_type": "JOB_COMPLETED",
            "environment": self._environment,
            "job_id": job_id,
            "user_id": job["user_id"],
            "correlation_id": job.get("correlation_id"),
            "status": "COMPLETED",
            "source_key": job.get("source_key"),
            "completed_at": job.get("completed_at"),
            "processing_duration_ms": job.get("processing_duration_ms"),
            "metadata": job.get("metadata", {}),
            "outputs": job.get("outputs", []),
        }
        return self._publish(
            event_type="JOB_COMPLETED",
            status="COMPLETED",
            subject=f"[{self._environment}] ServerlessVision Job Completed: {job_id}",
            payload=payload,
        )

    def notify_job_failed(self, job: dict[str, Any]) -> str | None:
        """Publish permanent failure alert when validation fails or retries exhaust."""
        job_id = job["job_id"]
        payload = {
            "event_type": "JOB_FAILED",
            "environment": self._environment,
            "job_id": job_id,
            "user_id": job["user_id"],
            "correlation_id": job.get("correlation_id"),
            "status": "FAILED",
            "source_key": job.get("source_key"),
            "failed_at": job.get("failed_at"),
            "attempt_count": job.get("attempt_count"),
            "error_code": job.get("error_code"),
            "error_category": job.get("error_category"),
            "error_message": job.get("error_message"),
        }
        return self._publish(
            event_type="JOB_FAILED",
            status="FAILED",
            subject=f"[{self._environment}] ServerlessVision Job FAILED: {job_id}",
            payload=payload,
        )
