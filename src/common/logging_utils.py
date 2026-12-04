"""Structured JSON logging with automatic sensitive-field redaction."""

from __future__ import annotations

import json
import logging
import re
from datetime import UTC, datetime
from typing import Any

_SENSITIVE_KEY_SUBSTRINGS = (
    "authorization",
    "token",
    "secret",
    "password",
    "credential",
    "presigned",
    "upload_url",
    "download_url",
    "signature",
    "jwt",
    "claims",
    "email",
    "cookie",
)

_URL_SIG_PATTERN = re.compile(
    r"(X-Amz-(?:Signature|Security-Token|Credential)=)[^&\s\"']+",
    re.IGNORECASE,
)
_BEARER_PATTERN = re.compile(r"(Bearer\s+)[A-Za-z0-9\-._~+/]+=*", re.IGNORECASE)

_STRUCTURED_FIELDS = (
    "request_id",
    "correlation_id",
    "job_id",
    "s3_object_key",
    "processing_stage",
    "status",
    "error_category",
    "processing_duration_ms",
)


def redact_value(value: Any, *, key_name: str = "") -> Any:
    """Recursively mask sensitive keys, presigned query tokens, and Bearer JWTs."""
    normalized_key = key_name.lower()
    if normalized_key and any(sub in normalized_key for sub in _SENSITIVE_KEY_SUBSTRINGS):
        return "[REDACTED]"

    if isinstance(value, dict):
        return {str(k): redact_value(v, key_name=str(k)) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact_value(item) for item in value]
    if isinstance(value, str):
        masked = _URL_SIG_PATTERN.sub(r"\1[REDACTED]", value)
        masked = _BEARER_PATTERN.sub(r"\1[REDACTED]", masked)
        return masked
    return value


class JsonLogFormatter(logging.Formatter):
    """Format Python log records as single-line JSON for CloudWatch Logs Insights."""

    def __init__(self, service_name: str) -> None:
        super().__init__()
        self.service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "level": record.levelname,
            "service": self.service_name,
            "logger": record.name,
            "message": redact_value(record.getMessage()),
        }

        for field in _STRUCTURED_FIELDS:
            val = getattr(record, field, None)
            if val is not None:
                payload[field] = redact_value(val, key_name=field)

        extra_details = getattr(record, "details", None)
        if isinstance(extra_details, dict) and extra_details:
            payload["details"] = redact_value(extra_details)

        if record.exc_info:
            payload["exception_type"] = (
                record.exc_info[0].__name__ if record.exc_info[0] else "Exception"
            )
            payload["exception"] = redact_value(self.formatException(record.exc_info))

        return json.dumps(payload, default=str, separators=(",", ":"))


class StructuredLogger:
    """Thin wrapper around stdlib logging carrying bound correlation fields."""

    def __init__(self, logger: logging.Logger, context: dict[str, Any] | None = None) -> None:
        self._logger = logger
        self._context: dict[str, Any] = dict(context or {})

    def bind(self, **kwargs: Any) -> StructuredLogger:
        """Return a new logger instance enriched with additional correlation fields."""
        merged = dict(self._context)
        for key, value in kwargs.items():
            if value is not None:
                merged[key] = value
        return StructuredLogger(self._logger, merged)

    def _log(
        self,
        level: int,
        message: str,
        *,
        exc_info: Any = None,
        details: dict[str, Any] | None = None,
        **fields: Any,
    ) -> None:
        if not self._logger.isEnabledFor(level):
            return
        extra = dict(self._context)
        for key, value in fields.items():
            if value is not None:
                extra[key] = value
        if details is not None:
            extra["details"] = details
        self._logger.log(level, message, exc_info=exc_info, extra=extra)

    def info(self, message: str, **kwargs: Any) -> None:
        self._log(logging.INFO, message, **kwargs)

    def warning(self, message: str, **kwargs: Any) -> None:
        self._log(logging.WARNING, message, **kwargs)

    def error(self, message: str, **kwargs: Any) -> None:
        self._log(logging.ERROR, message, **kwargs)

    def debug(self, message: str, **kwargs: Any) -> None:
        self._log(logging.DEBUG, message, **kwargs)


def get_logger(
    name: str, *, service: str = "serverlessvision", level: str = "INFO"
) -> StructuredLogger:
    """Configure and return a StructuredLogger emitting JSON lines to stdout."""
    base_logger = logging.getLogger(name)
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    base_logger.setLevel(numeric_level)
    base_logger.propagate = False

    if not base_logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(JsonLogFormatter(service))
        base_logger.addHandler(handler)
    else:
        for handler in base_logger.handlers:
            handler.setFormatter(JsonLogFormatter(service))

    return StructuredLogger(base_logger)
