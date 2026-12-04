"""Typed domain exception hierarchy for API and async media processing."""

from __future__ import annotations


class ServerlessVisionError(Exception):
    """Base error for all ServerlessVision domain exceptions."""

    code: str = "INTERNAL_ERROR"
    status_code: int = 500
    category: str = "INTERNAL"

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        status_code: int | None = None,
        category: str | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        if code is not None:
            self.code = code
        if status_code is not None:
            self.status_code = status_code
        if category is not None:
            self.category = category


class ValidationError(ServerlessVisionError):
    """Raised when client input fails schema or security validation."""

    code = "VALIDATION_ERROR"
    status_code = 400
    category = "CLIENT_VALIDATION"


class UnsupportedMediaTypeError(ValidationError):
    """Raised when an image MIME type or file extension is not permitted."""

    code = "UNSUPPORTED_MEDIA_TYPE"
    status_code = 415
    category = "CLIENT_VALIDATION"


class FileSizeExceededError(ValidationError):
    """Raised when declared or uploaded file size violates configured bounds."""

    code = "FILE_SIZE_EXCEEDED"
    status_code = 400
    category = "CLIENT_VALIDATION"


class UnauthorizedError(ServerlessVisionError):
    """Raised when Cognito JWT identity is missing or malformed."""

    code = "UNAUTHORIZED"
    status_code = 401
    category = "AUTH"


class ForbiddenError(ServerlessVisionError):
    """Raised when a user tries to access a job owned by another user."""

    code = "FORBIDDEN"
    status_code = 403
    category = "AUTHZ"


class NotFoundError(ServerlessVisionError):
    """Raised when a requested job or route does not exist."""

    code = "NOT_FOUND"
    status_code = 404
    category = "NOT_FOUND"


class PermanentProcessingError(ServerlessVisionError):
    """Non-retryable processing error (e.g. corrupt image, spoofed type, bomb)."""

    code = "PERMANENT_PROCESSING_ERROR"
    status_code = 422
    category = "PERMANENT"


class CorruptedImageError(PermanentProcessingError):
    """Raised when Pillow cannot verify or decode the uploaded image bytes."""

    code = "CORRUPTED_IMAGE"


class DecompressionBombError(PermanentProcessingError):
    """Raised when image pixel dimensions exceed the safe ceiling."""

    code = "DECOMPRESSION_BOMB"


class ContentTypeMismatchError(PermanentProcessingError):
    """Raised when actual image magic bytes disagree with declared MIME type."""

    code = "CONTENT_TYPE_MISMATCH"


class InvalidObjectKeyError(PermanentProcessingError):
    """Raised when an S3 event key violates expected prefix or UUID structure."""

    code = "INVALID_OBJECT_KEY"


class MissingSourceObjectError(PermanentProcessingError):
    """Raised when the source S3 object referenced by an event does not exist."""

    code = "SOURCE_OBJECT_NOT_FOUND"


class RetryableProcessingError(ServerlessVisionError):
    """Transient error that should be retried via SQS visibility timeout / DLQ."""

    code = "RETRYABLE_PROCESSING_ERROR"
    status_code = 503
    category = "TRANSIENT"
