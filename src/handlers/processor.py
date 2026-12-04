"""SQS-triggered AWS Lambda handler for asynchronous media processing."""

from __future__ import annotations

import json
import time
import uuid
from typing import Any

from common.config import DEFAULT_THUMBNAIL_PRESETS, AppConfig
from common.dynamodb_repo import JobRepository, JobStatus
from common.exceptions import (
    InvalidObjectKeyError,
    PermanentProcessingError,
    RetryableProcessingError,
)
from common.logging_utils import StructuredLogger, get_logger
from common.s3_service import S3MediaService
from common.sns_service import SnsNotificationService
from common.validation import parse_source_s3_key
from services.image_processor import process_image_bytes


def _dispatch_terminal_notification(
    *,
    job: dict[str, Any],
    repo: JobRepository,
    sns_service: SnsNotificationService,
    log: StructuredLogger,
    is_success: bool,
) -> None:
    """Publish completion or permanent failure SNS notification at most once."""
    job_id = job["job_id"]
    if not repo.claim_notification_dispatch(job_id):
        return
    try:
        if is_success:
            sns_service.notify_job_completed(job)
        else:
            sns_service.notify_job_failed(job)
        log.info(
            "Published SNS terminal notification",
            processing_stage="SNS_NOTIFY",
            status=job["status"],
        )
    except Exception:
        repo.release_notification_claim(job_id)
        raise


def _handle_existing_terminal_or_busy_job(
    *,
    existing: dict[str, Any] | None,
    repo: JobRepository,
    sns_service: SnsNotificationService,
    log: StructuredLogger,
    receive_count: int,
    max_receive_count: int,
) -> None:
    """Handle conditional lease acquisition failure idempotently."""
    if existing is None:
        raise PermanentProcessingError(
            "Job record no longer exists for S3 upload event.",
            code="JOB_NOT_FOUND",
        )

    status = existing.get("status")
    if status == JobStatus.COMPLETED:
        if not existing.get("notification_sent", False):
            _dispatch_terminal_notification(
                job=existing,
                repo=repo,
                sns_service=sns_service,
                log=log,
                is_success=True,
            )
        log.info(
            "Duplicate delivery skipped for completed job",
            processing_stage="IDEMPOTENCY_CHECK",
            status=JobStatus.COMPLETED,
        )
        return

    if status == JobStatus.FAILED and existing.get("error_category") == "PERMANENT":
        if not existing.get("notification_sent", False):
            _dispatch_terminal_notification(
                job=existing,
                repo=repo,
                sns_service=sns_service,
                log=log,
                is_success=False,
            )
        log.info(
            "Duplicate delivery skipped for permanently failed job",
            processing_stage="IDEMPOTENCY_CHECK",
            status=JobStatus.FAILED,
            error_category="PERMANENT",
        )
        return

    if receive_count >= max_receive_count:
        raise RetryableProcessingError(
            "Job remains locked in active processing after maximum receive attempts."
        )
    raise RetryableProcessingError("Job is currently being processed by another worker lease.")


def _process_s3_record(
    s3_record: dict[str, Any],
    *,
    receive_count: int,
    request_id: str,
    config: AppConfig,
    repo: JobRepository,
    s3_service: S3MediaService,
    sns_service: SnsNotificationService,
    log: StructuredLogger,
) -> None:
    """Process one S3 ObjectCreated notification record end to end."""
    started = time.perf_counter()
    event_name = str(s3_record.get("eventName", ""))
    if not event_name.startswith("ObjectCreated:"):
        log.info(
            "Ignoring non-creation S3 event",
            processing_stage="PARSE_EVENT",
            status="IGNORED",
            details={"event_name": event_name},
        )
        return

    s3_info = s3_record.get("s3") or {}
    bucket_name = (s3_info.get("bucket") or {}).get("name", "")
    raw_key = (s3_info.get("object") or {}).get("key", "")

    if config.source_bucket_name and bucket_name and bucket_name != config.source_bucket_name:
        raise InvalidObjectKeyError(
            f"Unexpected source bucket {bucket_name!r}; expected {config.source_bucket_name!r}."
        )

    parsed_key = parse_source_s3_key(raw_key)
    job_log = log.bind(
        job_id=parsed_key.job_id,
        s3_object_key=parsed_key.bucket_key,
    )

    existing_job = repo.get_job(parsed_key.job_id)
    if existing_job is None:
        raise PermanentProcessingError(
            f"No job record found for uploaded object key {parsed_key.bucket_key!r}.",
            code="JOB_NOT_FOUND",
        )

    if existing_job.get("correlation_id"):
        job_log = job_log.bind(correlation_id=existing_job["correlation_id"])

    if (
        existing_job.get("user_id") != parsed_key.user_id
        or existing_job.get("source_key") != parsed_key.bucket_key
    ):
        raise InvalidObjectKeyError("S3 object key does not match the job owner or expected key.")

    # Fast-path idempotency guard before attempting state transition
    if existing_job.get("status") == JobStatus.COMPLETED or (
        existing_job.get("status") == JobStatus.FAILED
        and existing_job.get("error_category") == "PERMANENT"
    ):
        _handle_existing_terminal_or_busy_job(
            existing=existing_job,
            repo=repo,
            sns_service=sns_service,
            log=job_log,
            receive_count=receive_count,
            max_receive_count=config.max_receive_count,
        )
        return

    now_epoch = int(time.time())
    acquired, current = repo.acquire_processing_lease(
        job_id=parsed_key.job_id,
        now_epoch=now_epoch,
        lease_seconds=config.processing_lease_seconds,
        attempt_count=receive_count,
        correlation_id=request_id,
    )
    if not acquired:
        _handle_existing_terminal_or_busy_job(
            existing=current,
            repo=repo,
            sns_service=sns_service,
            log=job_log,
            receive_count=receive_count,
            max_receive_count=config.max_receive_count,
        )
        return

    if current is None:
        raise PermanentProcessingError(
            "Job record missing after lease acquisition.", code="JOB_NOT_FOUND"
        )
    try:
        job_log.info(
            "Downloading source image from S3",
            processing_stage="DOWNLOAD_SOURCE",
            status=JobStatus.PROCESSING,
        )
        raw_bytes = s3_service.read_source_object(
            key=parsed_key.bucket_key,
            max_bytes=config.max_file_size_bytes,
        )

        job_log.info(
            "Validating and processing image with Pillow",
            processing_stage="PROCESS_IMAGE",
            status=JobStatus.PROCESSING,
        )
        requested_presets = tuple(
            (current.get("options") or {}).get("thumbnail_sizes") or DEFAULT_THUMBNAIL_PRESETS
        )
        processed = process_image_bytes(
            raw_bytes,
            expected_content_type=current.get("content_type"),
            thumbnail_sizes=requested_presets,
            max_image_pixels=config.max_image_pixels,
        )

        job_log.info(
            "Uploading generated thumbnails to processed bucket",
            processing_stage="UPLOAD_OUTPUTS",
            status=JobStatus.PROCESSING,
        )
        outputs: list[dict[str, Any]] = []
        for thumb in processed.thumbnails:
            out_key = f"processed/{parsed_key.user_id}/{parsed_key.job_id}/{thumb.filename}"
            s3_service.upload_processed_object(
                key=out_key,
                data=thumb.data,
                content_type=thumb.content_type,
            )
            outputs.append(
                {
                    "preset": thumb.preset,
                    "bucket": config.processed_bucket_name,
                    "key": out_key,
                    "content_type": thumb.content_type,
                    "width": thumb.width,
                    "height": thumb.height,
                    "size_bytes": thumb.size_bytes,
                }
            )

        duration_ms = int((time.perf_counter() - started) * 1000)
        completed_job = repo.mark_completed(
            job_id=parsed_key.job_id,
            metadata=processed.metadata,
            outputs=outputs,
            processing_duration_ms=duration_ms,
        )
        if completed_job is not None:
            _dispatch_terminal_notification(
                job=completed_job,
                repo=repo,
                sns_service=sns_service,
                log=job_log,
                is_success=True,
            )
            job_log.info(
                "Image processing completed successfully",
                processing_stage="COMPLETED",
                status=JobStatus.COMPLETED,
                processing_duration_ms=duration_ms,
                details={"output_count": len(outputs)},
            )

    except PermanentProcessingError as exc:
        duration_ms = int((time.perf_counter() - started) * 1000)
        job_log.warning(
            "Permanent processing failure; marking job FAILED",
            processing_stage="FAILED",
            status=JobStatus.FAILED,
            error_category=exc.category,
            processing_duration_ms=duration_ms,
            details={"error_code": exc.code, "reason": exc.message},
        )
        failed_job = repo.mark_failed(
            job_id=parsed_key.job_id,
            error_code=exc.code,
            error_category="PERMANENT",
            error_message=exc.message,
            attempt_count=receive_count,
            processing_duration_ms=duration_ms,
        )
        if failed_job is not None:
            try:
                _dispatch_terminal_notification(
                    job=failed_job,
                    repo=repo,
                    sns_service=sns_service,
                    log=job_log,
                    is_success=False,
                )
            except Exception:
                job_log.error(
                    "Failed to publish SNS notification for permanent failure",
                    processing_stage="SNS_NOTIFY",
                    status=JobStatus.FAILED,
                    error_category="TRANSIENT",
                    exc_info=True,
                )
        # Permanent client-content failures should not cycle repeatedly into DLQ
        return

    except Exception as exc:
        duration_ms = int((time.perf_counter() - started) * 1000)
        error_code = getattr(exc, "code", type(exc).__name__)
        if receive_count >= config.max_receive_count:
            job_log.error(
                "Processing exhausted retry attempts; marking FAILED for DLQ isolation",
                processing_stage="DLQ_EXHAUSTED",
                status=JobStatus.FAILED,
                error_category="TRANSIENT_EXHAUSTED",
                processing_duration_ms=duration_ms,
                exc_info=True,
            )
            failed_job = repo.mark_failed(
                job_id=parsed_key.job_id,
                error_code=str(error_code),
                error_category="TRANSIENT_EXHAUSTED",
                error_message=str(exc),
                attempt_count=receive_count,
                processing_duration_ms=duration_ms,
            )
            if failed_job is not None:
                try:
                    _dispatch_terminal_notification(
                        job=failed_job,
                        repo=repo,
                        sns_service=sns_service,
                        log=job_log,
                        is_success=False,
                    )
                except Exception:
                    job_log.error(
                        "Failed to publish SNS failure alert on retry exhaustion",
                        processing_stage="SNS_NOTIFY",
                        status=JobStatus.FAILED,
                        error_category="TRANSIENT",
                        exc_info=True,
                    )
            raise

        job_log.warning(
            "Transient error during processing; releasing lease for SQS retry",
            processing_stage="RETRY_BACKOFF",
            status=JobStatus.PENDING_RETRY,
            error_category="TRANSIENT",
            processing_duration_ms=duration_ms,
            details={"attempt": receive_count, "error_code": str(error_code)},
        )
        repo.mark_pending_retry(
            job_id=parsed_key.job_id,
            error_code=str(error_code),
            error_message=str(exc),
            attempt_count=receive_count,
        )
        raise


def handle_sqs_event(
    event: dict[str, Any],
    context: Any = None,
    *,
    config: AppConfig | None = None,
    repo: JobRepository | None = None,
    s3_service: S3MediaService | None = None,
    sns_service: SnsNotificationService | None = None,
    logger: StructuredLogger | None = None,
) -> dict[str, list[dict[str, str]]]:
    """Process an SQS batch of S3 ObjectCreated events with partial batch failures."""
    cfg = config or AppConfig.from_env()
    request_id = str(getattr(context, "aws_request_id", None) or uuid.uuid4())
    base_log = (
        logger or get_logger("serverlessvision.processor", service="processor", level=cfg.log_level)
    ).bind(request_id=request_id, correlation_id=request_id)

    repository = repo or JobRepository(cfg.jobs_table_name)
    media_s3 = s3_service or S3MediaService(
        source_bucket=cfg.source_bucket_name,
        processed_bucket=cfg.processed_bucket_name,
        region_name=cfg.aws_region,
    )
    notifier = sns_service or SnsNotificationService(
        topic_arn=cfg.notifications_topic_arn,
        environment=cfg.environment,
    )

    batch_failures: list[dict[str, str]] = []
    for sqs_record in event.get("Records", []):
        message_id = str(sqs_record.get("messageId", ""))
        attrs = sqs_record.get("attributes") or {}
        try:
            receive_count = max(1, int(attrs.get("ApproximateReceiveCount", "1")))
        except (TypeError, ValueError):
            receive_count = 1

        try:
            body_raw = sqs_record.get("body", "")
            payload = json.loads(body_raw) if isinstance(body_raw, str) else body_raw
        except json.JSONDecodeError:
            base_log.error(
                "Malformed JSON in SQS message body; acknowledging to prevent poison loop",
                processing_stage="PARSE_SQS",
                status="FAILED",
                error_category="PERMANENT",
                details={"message_id": message_id},
            )
            continue

        if isinstance(payload, dict) and payload.get("Event") == "s3:TestEvent":
            base_log.info(
                "Ignoring S3 bucket notification test event",
                processing_stage="PARSE_EVENT",
                status="IGNORED",
            )
            continue

        s3_records = payload.get("Records", []) if isinstance(payload, dict) else []
        if not s3_records:
            base_log.warning(
                "SQS message contained no S3 Records",
                processing_stage="PARSE_EVENT",
                status="IGNORED",
                details={"message_id": message_id},
            )
            continue

        try:
            for s3_record in s3_records:
                _process_s3_record(
                    s3_record,
                    receive_count=receive_count,
                    request_id=request_id,
                    config=cfg,
                    repo=repository,
                    s3_service=media_s3,
                    sns_service=notifier,
                    log=base_log,
                )
        except PermanentProcessingError as exc:
            base_log.warning(
                "Permanent processing error at event envelope level",
                processing_stage="PARSE_EVENT",
                status="FAILED",
                error_category=exc.category,
                details={"message_id": message_id, "error_code": exc.code, "reason": exc.message},
            )
        except Exception:
            if message_id:
                batch_failures.append({"itemIdentifier": message_id})
            else:
                raise

    return {"batchItemFailures": batch_failures}


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, list[dict[str, str]]]:
    """AWS Lambda entrypoint for SQS-triggered image processing."""
    return handle_sqs_event(event, context)
