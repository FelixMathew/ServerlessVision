"""API Gateway Lambda handler for Cognito-authenticated media job endpoints.

Supported routes (single consistent non-redundant workflow):
- POST /uploads         Create a job and return a short-lived presigned PUT URL
- GET  /jobs            List authenticated user's jobs with pagination
- GET  /jobs/{job_id}   Retrieve single job status, metadata, and download URLs
"""

from __future__ import annotations

import base64
import json
import re
import time
import uuid
from typing import Any

from common.config import AppConfig
from common.dynamodb_repo import JobRepository, JobStatus
from common.exceptions import (
    NotFoundError,
    ServerlessVisionError,
    UnauthorizedError,
    ValidationError,
)
from common.logging_utils import StructuredLogger, get_logger
from common.s3_service import S3MediaService
from common.validation import (
    parse_limit,
    validate_job_id,
    validate_status_filter,
    validate_upload_request,
)

_MAX_API_BODY_BYTES = 32 * 1024
_CORRELATION_HEADER_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


def _extract_user_id(event: dict[str, Any]) -> str:
    """Extract authenticated Cognito subject (sub) strictly from authorizer context."""
    request_context = event.get("requestContext") or {}
    authorizer = request_context.get("authorizer") or {}
    jwt_block = authorizer.get("jwt") or {}
    claims = jwt_block.get("claims") or authorizer.get("claims") or {}
    user_id = claims.get("sub")
    if not isinstance(user_id, str) or not user_id.strip():
        raise UnauthorizedError("Valid Cognito JWT authentication is required.")
    return user_id.strip()


def _extract_correlation_id(event: dict[str, Any], context: Any) -> tuple[str, str]:
    """Return (request_id, correlation_id) propagated across API and logs."""
    request_context = event.get("requestContext") or {}
    request_id = str(
        request_context.get("requestId")
        or getattr(context, "aws_request_id", None)
        or uuid.uuid4()
    )
    headers = {str(k).lower(): v for k, v in (event.get("headers") or {}).items()}
    header_corr = headers.get("x-correlation-id")
    if isinstance(header_corr, str) and _CORRELATION_HEADER_RE.match(header_corr.strip()):
        return request_id, header_corr.strip()
    return request_id, request_id


def _extract_method_and_path(event: dict[str, Any]) -> tuple[str, str]:
    request_context = event.get("requestContext") or {}
    http_info = request_context.get("http") or {}
    method = str(http_info.get("method") or event.get("httpMethod") or "").upper()
    path = str(event.get("rawPath") or event.get("path") or "").rstrip("/") or "/"
    return method, path


def _parse_json_body(event: dict[str, Any]) -> dict[str, Any]:
    raw_body = event.get("body")
    if raw_body is None or raw_body == "":
        raise ValidationError("Request body is required.")
    if not isinstance(raw_body, str):
        raise ValidationError("Request body must be JSON.")

    if event.get("isBase64Encoded"):
        try:
            raw_bytes = base64.b64decode(raw_body)
        except Exception as exc:
            raise ValidationError("Invalid base64-encoded request body.") from exc
    else:
        raw_bytes = raw_body.encode("utf-8")

    if len(raw_bytes) > _MAX_API_BODY_BYTES:
        raise ValidationError("Request body exceeds maximum allowed metadata payload size.")

    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValidationError("Malformed JSON request body.") from exc

    if not isinstance(parsed, dict):
        raise ValidationError("JSON request body must be an object.")
    return parsed


def _json_response(
    status_code: int,
    payload: dict[str, Any],
    *,
    config: AppConfig,
    correlation_id: str,
) -> dict[str, Any]:
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": "application/json",
            "Access-Control-Allow-Origin": config.allowed_origin,
            "Access-Control-Allow-Headers": "Authorization,Content-Type,X-Correlation-Id",
            "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
            "Vary": "Origin",
            "Cache-Control": "no-store",
            "X-Content-Type-Options": "nosniff",
            "X-Correlation-Id": correlation_id,
        },
        "body": json.dumps(payload, default=str, separators=(",", ":")),
    }


def _format_job_summary(item: dict[str, Any]) -> dict[str, Any]:
    """Return client-safe job projection omitting internal lease flags."""
    projected: dict[str, Any] = {
        "job_id": item["job_id"],
        "correlation_id": item.get("correlation_id"),
        "status": item["status"],
        "filename": item.get("filename"),
        "content_type": item.get("content_type"),
        "expected_size_bytes": item.get("expected_size_bytes"),
        "source_key": item.get("source_key"),
        "options": item.get("options", {}),
        "attempt_count": item.get("attempt_count", 0),
        "created_at": item.get("created_at"),
        "updated_at": item.get("updated_at"),
    }
    for optional_field in (
        "completed_at",
        "failed_at",
        "processing_duration_ms",
        "metadata",
        "outputs",
        "error_code",
        "error_category",
        "error_message",
    ):
        if optional_field in item:
            projected[optional_field] = item[optional_field]
    return projected


def _attach_download_urls(
    job: dict[str, Any],
    *,
    s3_service: S3MediaService,
    expires_in: int,
) -> dict[str, Any]:
    """Attach short-lived presigned GET URLs for completed job outputs."""
    formatted = _format_job_summary(job)
    if formatted.get("status") == JobStatus.COMPLETED and isinstance(
        formatted.get("outputs"), list
    ):
        enriched_outputs: list[dict[str, Any]] = []
        for output in formatted["outputs"]:
            out_copy = dict(output)
            key = out_copy.get("key")
            if isinstance(key, str) and key:
                out_copy["download_url"] = s3_service.generate_presigned_download_url(
                    key=key,
                    expires_in=expires_in,
                )
                out_copy["download_expires_in"] = expires_in
            enriched_outputs.append(out_copy)
        formatted["outputs"] = enriched_outputs
    return formatted


def _handle_create_upload(
    event: dict[str, Any],
    *,
    user_id: str,
    correlation_id: str,
    config: AppConfig,
    repo: JobRepository,
    s3_service: S3MediaService,
    log: StructuredLogger,
) -> dict[str, Any]:
    body = _parse_json_body(event)
    upload_req = validate_upload_request(body, config)

    job_id = str(uuid.uuid4())
    source_key = f"uploads/{user_id}/{job_id}/{upload_req.filename}"
    job_log = log.bind(job_id=job_id, s3_object_key=source_key, processing_stage="CREATE_UPLOAD")

    repo.create_job(
        job_id=job_id,
        user_id=user_id,
        correlation_id=correlation_id,
        source_bucket=config.source_bucket_name,
        source_key=source_key,
        filename=upload_req.filename,
        content_type=upload_req.content_type,
        expected_size_bytes=upload_req.file_size,
        thumbnail_sizes=upload_req.thumbnail_sizes,
    )

    presigned_url = s3_service.generate_presigned_upload_url(
        key=source_key,
        content_type=upload_req.content_type,
        expires_in=config.presigned_upload_expiry_seconds,
    )

    job_log.info("Upload job created and presigned URL issued", status=JobStatus.PENDING_UPLOAD)

    return _json_response(
        201,
        {
            "job_id": job_id,
            "correlation_id": correlation_id,
            "status": JobStatus.PENDING_UPLOAD,
            "upload": {
                "url": presigned_url,
                "method": "PUT",
                "expires_in": config.presigned_upload_expiry_seconds,
                "headers": {"Content-Type": upload_req.content_type},
                "s3_key": source_key,
            },
        },
        config=config,
        correlation_id=correlation_id,
    )


def _handle_list_jobs(
    event: dict[str, Any],
    *,
    user_id: str,
    correlation_id: str,
    config: AppConfig,
    repo: JobRepository,
    log: StructuredLogger,
) -> dict[str, Any]:
    params = event.get("queryStringParameters") or {}
    limit = parse_limit(params.get("limit"), default=20, maximum=50)
    next_token = params.get("next_token")
    status_filter = validate_status_filter(params.get("status"))

    items, cursor = repo.list_user_jobs(
        user_id=user_id,
        limit=limit,
        next_token=next_token,
        status_filter=status_filter,
    )
    projected = [_format_job_summary(item) for item in items]

    log.info(
        "Listed user jobs",
        processing_stage="LIST_JOBS",
        status="OK",
        details={"count": len(projected), "has_more": cursor is not None},
    )
    return _json_response(
        200,
        {
            "items": projected,
            "count": len(projected),
            "next_token": cursor,
        },
        config=config,
        correlation_id=correlation_id,
    )


def _handle_get_job(
    raw_job_id: str,
    *,
    user_id: str,
    correlation_id: str,
    config: AppConfig,
    repo: JobRepository,
    s3_service: S3MediaService,
    log: StructuredLogger,
) -> dict[str, Any]:
    job_id = validate_job_id(raw_job_id)
    job = repo.get_job_for_user(job_id, user_id)
    enriched = _attach_download_urls(
        job,
        s3_service=s3_service,
        expires_in=config.presigned_download_expiry_seconds,
    )
    log.info(
        "Retrieved job details",
        job_id=job_id,
        s3_object_key=job.get("source_key"),
        processing_stage="GET_JOB",
        status=job.get("status"),
    )
    return _json_response(200, enriched, config=config, correlation_id=correlation_id)


def handle_api_request(
    event: dict[str, Any],
    context: Any = None,
    *,
    config: AppConfig | None = None,
    repo: JobRepository | None = None,
    s3_service: S3MediaService | None = None,
    logger: StructuredLogger | None = None,
) -> dict[str, Any]:
    """Testable API entrypoint supporting dependency injection for unit tests."""
    started = time.perf_counter()
    cfg = config or AppConfig.from_env()
    request_id, correlation_id = _extract_correlation_id(event, context)
    log = (logger or get_logger("serverlessvision.api", service="api", level=cfg.log_level)).bind(
        request_id=request_id,
        correlation_id=correlation_id,
    )

    repository = repo or JobRepository(cfg.jobs_table_name)
    media_s3 = s3_service or S3MediaService(
        source_bucket=cfg.source_bucket_name,
        processed_bucket=cfg.processed_bucket_name,
        region_name=cfg.aws_region,
    )

    try:
        method, path = _extract_method_and_path(event)
        if method == "OPTIONS":
            return _json_response(204, {}, config=cfg, correlation_id=correlation_id)

        user_id = _extract_user_id(event)
        if method == "POST" and path == "/uploads":
            return _handle_create_upload(
                event,
                user_id=user_id,
                correlation_id=correlation_id,
                config=cfg,
                repo=repository,
                s3_service=media_s3,
                log=log,
            )
        if method == "GET" and path == "/jobs":
            return _handle_list_jobs(
                event,
                user_id=user_id,
                correlation_id=correlation_id,
                config=cfg,
                repo=repository,
                log=log,
            )
        if method == "GET" and path.startswith("/jobs/"):
            path_params = event.get("pathParameters") or {}
            raw_job_id = path_params.get("job_id") or path.split("/jobs/", 1)[1]
            if "/" in raw_job_id:
                raise NotFoundError("Route not found.")
            return _handle_get_job(
                raw_job_id,
                user_id=user_id,
                correlation_id=correlation_id,
                config=cfg,
                repo=repository,
                s3_service=media_s3,
                log=log,
            )

        raise NotFoundError(f"Unsupported route: {method} {path}")

    except ServerlessVisionError as exc:
        duration_ms = int((time.perf_counter() - started) * 1000)
        log.warning(
            "API request rejected",
            processing_stage="API_REQUEST",
            status="ERROR",
            error_category=exc.category,
            processing_duration_ms=duration_ms,
            details={"error_code": exc.code, "reason": exc.message},
        )
        return _json_response(
            exc.status_code,
            {
                "error": {
                    "code": exc.code,
                    "message": exc.message,
                    "request_id": request_id,
                    "correlation_id": correlation_id,
                }
            },
            config=cfg,
            correlation_id=correlation_id,
        )
    except Exception:
        duration_ms = int((time.perf_counter() - started) * 1000)
        log.error(
            "Unhandled API exception",
            processing_stage="API_REQUEST",
            status="ERROR",
            error_category="INTERNAL",
            processing_duration_ms=duration_ms,
            exc_info=True,
        )
        return _json_response(
            500,
            {
                "error": {
                    "code": "INTERNAL_ERROR",
                    "message": "An unexpected internal error occurred.",
                    "request_id": request_id,
                    "correlation_id": correlation_id,
                }
            },
            config=cfg,
            correlation_id=correlation_id,
        )


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """AWS Lambda entrypoint for API Gateway HTTP API requests."""
    return handle_api_request(event, context)
