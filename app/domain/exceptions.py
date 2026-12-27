from typing import Any


class AppError(Exception):
    """Base application error mapped to an HTTP response."""

    def __init__(self, message: str, status_code: int = 400, detail: Any = None) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.detail = detail if detail is not None else message


class CSVValidationError(AppError):
    """Raised when an uploaded CSV fails structural or row-level validation."""

    def __init__(self, message: str, errors: list[dict[str, Any]] | None = None) -> None:
        self.errors = errors or []
        super().__init__(
            message=message,
            status_code=400,
            detail={"message": message, "errors": self.errors},
        )


class PayloadTooLargeError(AppError):
    """Raised when an uploaded CSV exceeds the configured size limit."""

    def __init__(self, message: str) -> None:
        super().__init__(message=message, status_code=413)


class BatchNotFoundError(AppError):
    """Raised when a requested batch ID does not exist in the store."""

    def __init__(self, batch_id: str) -> None:
        super().__init__(message=f"Batch '{batch_id}' not found", status_code=404)


class BatchStateConflictError(AppError):
    """Raised when a batch cannot transition for the requested operation."""

    def __init__(self, message: str) -> None:
        super().__init__(message=message, status_code=409)


class UpstreamAPIError(Exception):
    """Raised when communication with the upstream Hospital Directory API fails."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        retryable: bool = False,
        ambiguous: bool = False,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.retryable = retryable
        self.ambiguous = ambiguous
        self.retry_after = retry_after
