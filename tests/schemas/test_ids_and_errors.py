"""Tests for prefixed Crockford ULID generation and typed error envelopes."""

import json
from typing import cast

import pytest

from diacheirisi.schemas.errors import (
    AuthRequiredError,
    BudgetExceededError,
    DiacheirisiError,
    ErrorEnvelope,
    IdempotencyConflictError,
    IntegrationConflictError,
    NotFoundError,
    OriginRejectedError,
    PolicyDeniedError,
    RateLimitedError,
    ScopeViolationError,
    SetupRequiredError,
    StaleVersionError,
    StateConflictError,
    StorageError,
    TargetDivergedError,
    TurnNotActiveError,
    UnknownOutcomeError,
    UnsupportedCapabilityError,
    ValidationError,
    WorkflowInvalidError,
    WorkspaceQuarantinedError,
)
from diacheirisi.schemas.ids import VALID_ID_PREFIXES, IdPrefix, is_valid_prefixed_ulid, new_ulid


# Verify new_ulid generates valid, unique, lexicographically sortable prefixed ULIDs.
def test_prefixed_ulids_are_valid_unique_and_sortable() -> None:
    generated: set[str] = set()
    for prefix_str in VALID_ID_PREFIXES:
        prefix = cast("IdPrefix", prefix_str)
        first = new_ulid(prefix, timestamp_ms=1_700_000_000_000)
        second = new_ulid(prefix, timestamp_ms=1_700_000_000_001)
        assert is_valid_prefixed_ulid(first, expected_prefix=prefix)
        assert is_valid_prefixed_ulid(second, expected_prefix=prefix)
        assert first < second
        generated.add(first)
        generated.add(second)

    assert len(generated) == len(VALID_ID_PREFIXES) * 2
    batch = {new_ulid("task") for _ in range(100)}
    assert len(batch) == 100

    phase2_prefixes: tuple[IdPrefix, ...] = (
        "wdef",
        "cand",
        "pres",
        "tdep",
        "adep",
        "bdg",
        "unalloc",
    )
    assert set(phase2_prefixes).issubset(VALID_ID_PREFIXES)
    for p2_prefix in phase2_prefixes:
        sample = new_ulid(p2_prefix)
        assert sample.startswith(f"{p2_prefix}_")
        assert is_valid_prefixed_ulid(sample, expected_prefix=p2_prefix)

    phase4_prefixes: tuple[IdPrefix, ...] = ("alrt", "rec", "ext", "ntf")
    assert set(phase4_prefixes).issubset(VALID_ID_PREFIXES)
    for p4_prefix in phase4_prefixes:
        sample = new_ulid(p4_prefix)
        assert sample.startswith(f"{p4_prefix}_")
        assert is_valid_prefixed_ulid(sample, expected_prefix=p4_prefix)


# Verify is_valid_prefixed_ulid rejects malformed strings, wrong prefixes, and overflow bits.
@pytest.mark.parametrize(
    "candidate",
    [
        "task01J0000000000000000000000",
        "unknown_01J00000000000000000000000",
        "task_01J0000000000000000000000",
        "task_01J000000000000000000000000",
        "task_81J00000000000000000000000",
        "task_01I00000000000000000000000",
        "task_01L00000000000000000000000",
        "task_01O00000000000000000000000",
        "task_01U00000000000000000000000",
        "task_01j00000000000000000000000",
    ],
)
def test_rejects_invalid_prefixed_ulids(candidate: str) -> None:
    assert not is_valid_prefixed_ulid(candidate)


# Verify expected_prefix enforces exact prefix match and timestamp bounds are checked.
def test_ulid_prefix_mismatch_and_timestamp_bounds() -> None:
    task_id = new_ulid("task")
    assert is_valid_prefixed_ulid(task_id, expected_prefix="task")
    assert not is_valid_prefixed_ulid(task_id, expected_prefix="run")

    with pytest.raises(ValueError, match="48-bit"):
        new_ulid("task", timestamp_ms=-1)
    with pytest.raises(ValueError, match="48-bit"):
        new_ulid("task", timestamp_ms=1 << 48)


# Verify all DiacheirisiError subclasses map stable error codes, HTTP statuses, and envelopes.
@pytest.mark.parametrize(
    ("error_cls", "expected_code", "expected_status", "expected_retryable"),
    [
        (ValidationError, "INVALID_INPUT", 400, False),
        (WorkflowInvalidError, "INVALID_WORKFLOW", 422, False),
        (AuthRequiredError, "UNAUTHENTICATED", 401, False),
        (PolicyDeniedError, "POLICY_DENIED", 403, False),
        (OriginRejectedError, "FORBIDDEN_ORIGIN", 403, False),
        (NotFoundError, "NOT_FOUND", 404, False),
        (StaleVersionError, "STALE_VERSION", 409, False),
        (IdempotencyConflictError, "IDEMPOTENCY_CONFLICT", 409, False),
        (TurnNotActiveError, "TURN_NOT_ACTIVE", 409, False),
        (StateConflictError, "INVALID_STATE_TRANSITION", 409, False),
        (TargetDivergedError, "TARGET_DIVERGED", 409, False),
        (IntegrationConflictError, "INTEGRATION_CONFLICT", 409, False),
        (RateLimitedError, "LOCAL_RATE_LIMIT", 429, True),
        (SetupRequiredError, "SETUP_REQUIRED", 503, False),
        (UnsupportedCapabilityError, "UNSUPPORTED_CAPABILITY", 503, False),
        (StorageError, "STORAGE_ERROR", 503, False),
        (UnknownOutcomeError, "UNKNOWN_OUTCOME", 503, False),
        (ScopeViolationError, "SCOPE_VIOLATION", 403, False),
        (BudgetExceededError, "BUDGET_EXCEEDED", 409, False),
        (WorkspaceQuarantinedError, "WORKSPACE_QUARANTINED", 409, False),
    ],
)
def test_error_hierarchy_codes_and_envelope_serialization(
    error_cls: type[DiacheirisiError],
    expected_code: str,
    expected_status: int,
    expected_retryable: bool,
) -> None:
    corr_id = new_ulid("op")
    err = error_cls("failure details", details={"currentVersion": 4})
    assert err.code == expected_code
    assert err.http_status == expected_status
    assert err.retryable is expected_retryable

    envelope = err.to_envelope(correlation_id=corr_id)
    assert isinstance(envelope, ErrorEnvelope)
    payload = json.loads(envelope.model_dump_json(by_alias=True))
    assert payload == {
        "error": {
            "code": expected_code,
            "message": "failure details",
            "correlationId": corr_id,
            "retryable": expected_retryable,
            "details": {"currentVersion": 4},
        }
    }
