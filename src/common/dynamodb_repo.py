"""DynamoDB job state repository with conditional transitions and GSI pagination."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import boto3
from boto3.dynamodb.conditions import Attr, Key
from botocore.exceptions import ClientError

from common.exceptions import (
    ForbiddenError,
    NotFoundError,
    RetryableProcessingError,
)
from common.validation import decode_cursor, encode_cursor


class JobStatus:
    """Canonical lifecycle statuses for media-processing jobs."""

    PENDING_UPLOAD = "PENDING_UPLOAD"
    PROCESSING = "PROCESSING"
    PENDING_RETRY = "PENDING_RETRY"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


_TRANSIENT_DYNAMO_ERRORS = frozenset(
    {
        "ProvisionedThroughputExceededException",
        "RequestLimitExceeded",
        "InternalServerError",
        "ServiceUnavailable",
        "ThrottlingException",
    }
)


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def deserialize_dynamo_value(value: Any) -> Any:
    """Recursively convert DynamoDB Decimal numbers into native int or float."""
    if isinstance(value, Decimal):
        if value % 1 == 0:
            return int(value)
        return float(value)
    if isinstance(value, dict):
        return {k: deserialize_dynamo_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [deserialize_dynamo_value(item) for item in value]
    return value


def _handle_dynamo_client_error(exc: ClientError, context: str) -> None:
    error_code = exc.response.get("Error", {}).get("Code", "Unknown")
    if error_code in _TRANSIENT_DYNAMO_ERRORS:
        raise RetryableProcessingError(
            f"Transient DynamoDB error during {context}: {error_code}"
        ) from exc
    raise exc


class JobRepository:
    """Encapsulates all DynamoDB persistence operations for ServerlessVision jobs."""

    USER_JOBS_INDEX = "UserJobsIndex"

    def __init__(self, table_name: str, *, dynamodb_resource: Any = None) -> None:
        self._table_name = table_name
        self._dynamodb = dynamodb_resource or boto3.resource("dynamodb")
        self._table = self._dynamodb.Table(table_name)

    def create_job(
        self,
        *,
        job_id: str,
        user_id: str,
        correlation_id: str,
        source_bucket: str,
        source_key: str,
        filename: str,
        content_type: str,
        expected_size_bytes: int,
        thumbnail_sizes: tuple[str, ...],
    ) -> dict[str, Any]:
        """Persist a new job in PENDING_UPLOAD state."""
        now = _utc_now_iso()
        item: dict[str, Any] = {
            "job_id": job_id,
            "user_id": user_id,
            "correlation_id": correlation_id,
            "status": JobStatus.PENDING_UPLOAD,
            "source_bucket": source_bucket,
            "source_key": source_key,
            "filename": filename,
            "content_type": content_type,
            "expected_size_bytes": expected_size_bytes,
            "options": {"thumbnail_sizes": list(thumbnail_sizes)},
            "attempt_count": 0,
            "notification_sent": False,
            "created_at": now,
            "updated_at": now,
        }
        try:
            self._table.put_item(
                Item=item,
                ConditionExpression="attribute_not_exists(job_id)",
            )
        except ClientError as exc:
            _handle_dynamo_client_error(exc, "create_job")
            raise
        return deserialize_dynamo_value(item)

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        """Fetch raw job record by job_id, or None if not found."""
        try:
            response = self._table.get_item(Key={"job_id": job_id}, ConsistentRead=True)
        except ClientError as exc:
            _handle_dynamo_client_error(exc, "get_job")
            raise
        item = response.get("Item")
        return deserialize_dynamo_value(item) if item else None

    def get_job_for_user(self, job_id: str, user_id: str) -> dict[str, Any]:
        """Fetch job by ID and enforce caller ownership."""
        item = self.get_job(job_id)
        if item is None:
            raise NotFoundError(f"Job {job_id} was not found.")
        if item.get("user_id") != user_id:
            raise ForbiddenError("You do not have permission to access this job.")
        return item

    def list_user_jobs(
        self,
        *,
        user_id: str,
        limit: int = 20,
        next_token: str | None = None,
        status_filter: str | None = None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        """List jobs owned by user_id ordered newest-first using UserJobsIndex."""
        query_kwargs: dict[str, Any] = {
            "IndexName": self.USER_JOBS_INDEX,
            "KeyConditionExpression": Key("user_id").eq(user_id),
            "ScanIndexForward": False,
            "Limit": limit,
        }
        if next_token:
            query_kwargs["ExclusiveStartKey"] = decode_cursor(next_token, expected_user_id=user_id)
        if status_filter:
            query_kwargs["FilterExpression"] = Attr("status").eq(status_filter)

        try:
            response = self._table.query(**query_kwargs)
        except ClientError as exc:
            _handle_dynamo_client_error(exc, "list_user_jobs")
            raise

        items = [deserialize_dynamo_value(item) for item in response.get("Items", [])]
        last_key = response.get("LastEvaluatedKey")
        cursor = encode_cursor(last_key) if last_key else None
        return items, cursor

    def acquire_processing_lease(
        self,
        *,
        job_id: str,
        now_epoch: int,
        lease_seconds: int,
        attempt_count: int,
        correlation_id: str | None = None,
    ) -> tuple[bool, dict[str, Any] | None]:
        """Atomically transition a job into PROCESSING with an expiring lease.

        Allows acquiring from:
        - PENDING_UPLOAD
        - PENDING_RETRY
        - PROCESSING only if the previous worker's lease expired
        - FAILED only if the previous failure was TRANSIENT_EXHAUSTED (DLQ redrive)
        """
        now_iso = _utc_now_iso()
        lease_expires = now_epoch + lease_seconds
        update_expr = (
            "SET #status = :processing, "
            "processing_started_at = :now_iso, "
            "processing_lease_expires_at = :lease_exp, "
            "attempt_count = :attempt, "
            "updated_at = :now_iso"
        )
        expr_values: dict[str, Any] = {
            ":processing": JobStatus.PROCESSING,
            ":pending_upload": JobStatus.PENDING_UPLOAD,
            ":pending_retry": JobStatus.PENDING_RETRY,
            ":failed": JobStatus.FAILED,
            ":transient_exhausted": "TRANSIENT_EXHAUSTED",
            ":now_iso": now_iso,
            ":now_epoch": now_epoch,
            ":lease_exp": lease_expires,
            ":attempt": attempt_count,
        }
        if correlation_id:
            update_expr += ", correlation_id = if_not_exists(correlation_id, :corr_id)"
            expr_values[":corr_id"] = correlation_id

        condition = (
            "attribute_exists(job_id) AND ("
            "#status IN (:pending_upload, :pending_retry) OR "
            "(#status = :processing AND processing_lease_expires_at < :now_epoch) OR "
            "(#status = :failed AND error_category = :transient_exhausted)"
            ")"
        )
        try:
            response = self._table.update_item(
                Key={"job_id": job_id},
                UpdateExpression=update_expr,
                ConditionExpression=condition,
                ExpressionAttributeNames={"#status": "status"},
                ExpressionAttributeValues=expr_values,
                ReturnValues="ALL_NEW",
            )
            return True, deserialize_dynamo_value(response["Attributes"])
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code == "ConditionalCheckFailedException":
                return False, self.get_job(job_id)
            _handle_dynamo_client_error(exc, "acquire_processing_lease")
            raise

    def mark_pending_retry(
        self,
        *,
        job_id: str,
        error_code: str,
        error_message: str,
        attempt_count: int,
    ) -> None:
        """Record a transient error and release the processing lease for SQS retry."""
        now_iso = _utc_now_iso()
        try:
            self._table.update_item(
                Key={"job_id": job_id},
                UpdateExpression=(
                    "SET #status = :pending_retry, "
                    "error_code = :err_code, "
                    "error_category = :err_cat, "
                    "error_message = :err_msg, "
                    "attempt_count = :attempt, "
                    "updated_at = :now_iso "
                    "REMOVE processing_lease_expires_at"
                ),
                ConditionExpression="#status = :processing",
                ExpressionAttributeNames={"#status": "status"},
                ExpressionAttributeValues={
                    ":pending_retry": JobStatus.PENDING_RETRY,
                    ":processing": JobStatus.PROCESSING,
                    ":err_code": error_code,
                    ":err_cat": "TRANSIENT",
                    ":err_msg": error_message[:512],
                    ":attempt": attempt_count,
                    ":now_iso": now_iso,
                },
            )
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code == "ConditionalCheckFailedException":
                return
            _handle_dynamo_client_error(exc, "mark_pending_retry")
            raise

    def mark_completed(
        self,
        *,
        job_id: str,
        metadata: dict[str, Any],
        outputs: list[dict[str, Any]],
        processing_duration_ms: int,
    ) -> dict[str, Any] | None:
        """Transition PROCESSING -> COMPLETED and persist metadata and outputs."""
        now_iso = _utc_now_iso()
        try:
            response = self._table.update_item(
                Key={"job_id": job_id},
                UpdateExpression=(
                    "SET #status = :completed, "
                    "metadata = :metadata, "
                    "outputs = :outputs, "
                    "completed_at = :now_iso, "
                    "updated_at = :now_iso, "
                    "processing_duration_ms = :duration_ms "
                    "REMOVE processing_lease_expires_at, error_code, "
                    "error_category, error_message, failed_at"
                ),
                ConditionExpression="#status = :processing",
                ExpressionAttributeNames={"#status": "status"},
                ExpressionAttributeValues={
                    ":completed": JobStatus.COMPLETED,
                    ":processing": JobStatus.PROCESSING,
                    ":metadata": metadata,
                    ":outputs": outputs,
                    ":now_iso": now_iso,
                    ":duration_ms": processing_duration_ms,
                },
                ReturnValues="ALL_NEW",
            )
            return deserialize_dynamo_value(response["Attributes"])
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code == "ConditionalCheckFailedException":
                return None
            _handle_dynamo_client_error(exc, "mark_completed")
            raise

    def mark_failed(
        self,
        *,
        job_id: str,
        error_code: str,
        error_category: str,
        error_message: str,
        attempt_count: int,
        processing_duration_ms: int,
    ) -> dict[str, Any] | None:
        """Mark a job as FAILED (permanent validation error or retries exhausted)."""
        now_iso = _utc_now_iso()
        try:
            response = self._table.update_item(
                Key={"job_id": job_id},
                UpdateExpression=(
                    "SET #status = :failed, "
                    "error_code = :err_code, "
                    "error_category = :err_cat, "
                    "error_message = :err_msg, "
                    "attempt_count = :attempt, "
                    "failed_at = :now_iso, "
                    "updated_at = :now_iso, "
                    "processing_duration_ms = :duration_ms, "
                    "notification_sent = :false_val "
                    "REMOVE processing_lease_expires_at"
                ),
                ConditionExpression=(
                    "attribute_exists(job_id) AND #status <> :completed AND "
                    "(#status <> :failed OR error_category <> :permanent)"
                ),
                ExpressionAttributeNames={"#status": "status"},
                ExpressionAttributeValues={
                    ":failed": JobStatus.FAILED,
                    ":completed": JobStatus.COMPLETED,
                    ":permanent": "PERMANENT",
                    ":err_code": error_code,
                    ":err_cat": error_category,
                    ":err_msg": error_message[:512],
                    ":attempt": attempt_count,
                    ":now_iso": now_iso,
                    ":duration_ms": processing_duration_ms,
                    ":false_val": False,
                },
                ReturnValues="ALL_NEW",
            )
            return deserialize_dynamo_value(response["Attributes"])
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code == "ConditionalCheckFailedException":
                return None
            _handle_dynamo_client_error(exc, "mark_failed")
            raise

    def claim_notification_dispatch(self, job_id: str) -> bool:
        """Atomically claim the right to publish the terminal SNS notification once."""
        now_iso = _utc_now_iso()
        try:
            self._table.update_item(
                Key={"job_id": job_id},
                UpdateExpression="SET notification_sent = :true_val, notified_at = :now_iso",
                ConditionExpression=(
                    "attribute_exists(job_id) AND "
                    "(notification_sent = :false_val OR attribute_not_exists(notification_sent))"
                ),
                ExpressionAttributeValues={
                    ":true_val": True,
                    ":false_val": False,
                    ":now_iso": now_iso,
                },
            )
            return True
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code == "ConditionalCheckFailedException":
                return False
            _handle_dynamo_client_error(exc, "claim_notification_dispatch")
            raise

    def release_notification_claim(self, job_id: str) -> None:
        """Reset notification_sent=False if SNS publish failed transiently."""
        try:
            self._table.update_item(
                Key={"job_id": job_id},
                UpdateExpression="SET notification_sent = :false_val REMOVE notified_at",
                ConditionExpression="attribute_exists(job_id)",
                ExpressionAttributeValues={":false_val": False},
            )
        except ClientError:
            # Best-effort reset; do not mask original SNS exception
            return
