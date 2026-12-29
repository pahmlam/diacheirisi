"""Typed Diacheirisi error hierarchy and API error envelope schemas."""

from pydantic import Field

from diacheirisi.schemas._base import StrictCamelModel


class ErrorDetail(StrictCamelModel):
    """Structured error body serialized inside the API error envelope."""

    code: str
    message: str
    correlation_id: str | None = None
    retryable: bool = False
    details: dict[str, object] = Field(default_factory=dict)


class ErrorEnvelope(StrictCamelModel):
    """Top-level API error response envelope."""

    error: ErrorDetail


class DiacheirisiError(Exception):
    """Base domain and API error carrying a stable error code and HTTP mapping."""

    code: str = "INTERNAL_ERROR"
    http_status: int = 500
    retryable: bool = False

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        http_status: int | None = None,
        retryable: bool | None = None,
        details: dict[str, object] | None = None,
    ) -> None:
        """Initialize the error with message, stable code, status, and optional details."""
        super().__init__(message)
        self.message = message
        if code is not None:
            self.code = code
        if http_status is not None:
            self.http_status = http_status
        if retryable is not None:
            self.retryable = retryable
        self.details: dict[str, object] = dict(details) if details is not None else {}

    def to_envelope(self, *, correlation_id: str | None = None) -> ErrorEnvelope:
        """Convert this exception into a serialized API ErrorEnvelope."""
        return ErrorEnvelope(
            error=ErrorDetail(
                code=self.code,
                message=self.message,
                correlation_id=correlation_id,
                retryable=self.retryable,
                details=self.details,
            )
        )


class ValidationError(DiacheirisiError):
    """Raised when external input or configuration fails schema/value validation."""

    code = "INVALID_INPUT"
    http_status = 400


class WorkflowInvalidError(DiacheirisiError):
    """Raised when a workflow definition or DAG structure is invalid."""

    code = "INVALID_WORKFLOW"
    http_status = 422


class AuthRequiredError(DiacheirisiError):
    """Raised when a local session cookie or authentication is missing or invalid."""

    code = "UNAUTHENTICATED"
    http_status = 401


class PolicyDeniedError(DiacheirisiError):
    """Raised when an action violates effective policy or permission invariants."""

    code = "POLICY_DENIED"
    http_status = 403


class OriginRejectedError(DiacheirisiError):
    """Raised when Host/Origin/Referer checks reject a potentially spoofed request."""

    code = "FORBIDDEN_ORIGIN"
    http_status = 403


class NotFoundError(DiacheirisiError):
    """Raised when a requested resource does not exist."""

    code = "NOT_FOUND"
    http_status = 404


class StaleVersionError(DiacheirisiError):
    """Raised when If-Match or expectedVersion does not match current resource revision."""

    code = "STALE_VERSION"
    http_status = 409


class IdempotencyConflictError(DiacheirisiError):
    """Raised when an Idempotency-Key is reused with a different canonical payload."""

    code = "IDEMPOTENCY_CONFLICT"
    http_status = 409


class TurnNotActiveError(DiacheirisiError):
    """Raised when attempting to steer or interrupt a turn that is no longer active."""

    code = "TURN_NOT_ACTIVE"
    http_status = 409


class StateConflictError(DiacheirisiError):
    """Raised when an entity state transition is illegal from its current state."""

    code = "INVALID_STATE_TRANSITION"
    http_status = 409


class TargetDivergedError(DiacheirisiError):
    """Raised when target branch HEAD moved or working tree is dirty during apply."""

    code = "TARGET_DIVERGED"
    http_status = 409


class IntegrationConflictError(DiacheirisiError):
    """Raised when merging upstream candidates produces a Git conflict."""

    code = "INTEGRATION_CONFLICT"
    http_status = 409


class RateLimitedError(DiacheirisiError):
    """Raised when local API rate limiting or quota throttling rejects a call."""

    code = "LOCAL_RATE_LIMIT"
    http_status = 429
    retryable = True


class SetupRequiredError(DiacheirisiError):
    """Raised when Codex login or local runtime setup prerequisites are unmet."""

    code = "SETUP_REQUIRED"
    http_status = 503


class UnsupportedCapabilityError(DiacheirisiError):
    """Raised when a requested runtime capability is unsupported in the current mode."""

    code = "UNSUPPORTED_CAPABILITY"
    http_status = 503


class StorageError(DiacheirisiError):
    """Raised when SQLite or artifact storage fails closed."""

    code = "STORAGE_ERROR"
    http_status = 503


class UnknownOutcomeError(DiacheirisiError):
    """Raised when an RPC or side-effect outcome is ambiguous and requires reconciliation."""

    code = "UNKNOWN_OUTCOME"
    http_status = 503


class ScopeViolationError(DiacheirisiError):
    """Raised when modified paths exceed allowed write scope or touch denied paths."""

    code = "SCOPE_VIOLATION"
    http_status = 403


class BudgetExceededError(DiacheirisiError):
    """Raised when an attempt or run exhausts its allocated budget or headroom."""

    code = "BUDGET_EXCEEDED"
    http_status = 409


class WorkspaceQuarantinedError(DiacheirisiError):
    """Raised when a workspace is quarantined pending explicit user verification."""

    code = "WORKSPACE_QUARANTINED"
    http_status = 409
