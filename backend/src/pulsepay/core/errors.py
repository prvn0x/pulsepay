class AppError(Exception):
    """A request that cannot be fulfilled, with a stable machine-readable code."""

    status = 400
    code = "BAD_REQUEST"

    def __init__(self, message: str, *, code: str | None = None, status: int | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.code = code or self.code
        self.status = status or self.status

    def body(self) -> dict[str, dict[str, str]]:
        return {"error": {"code": self.code, "message": self.message}}


class NotFound(AppError):
    status = 404
    code = "NOT_FOUND"


class IdempotencyConflict(AppError):
    status = 409
    code = "IDEMPOTENCY_KEY_REUSED"


class Unprocessable(AppError):
    status = 422
    code = "UNPROCESSABLE"


class PayloadTooLarge(AppError):
    status = 413
    code = "PAYLOAD_TOO_LARGE"
