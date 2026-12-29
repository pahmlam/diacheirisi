"""Pure generation-fenced lease and path-reservation records and timing helpers (§9.4)."""

from dataclasses import dataclass
from typing import Literal

from diacheirisi.schemas.enums import LeaseResourceType, LeaseState, PathAccessMode
from diacheirisi.schemas.errors import StateConflictError


@dataclass(frozen=True, slots=True)
class LeaseRecord:
    """Immutable snapshot of a generation-fenced resource lease."""

    id: str
    resource_type: LeaseResourceType
    resource_key: str
    owner_id: str
    generation: int
    ttl_seconds: int
    expires_at_ms: int
    renewed_at_ms: int
    state: LeaseState
    created_at_ms: int
    updated_at_ms: int


@dataclass(frozen=True, slots=True)
class PathReservationRecord:
    """Immutable snapshot of a scheduler path reservation tied to a lease."""

    id: str
    lease_id: str
    run_id: str
    task_id: str
    attempt_id: str | None
    repo_identity: str
    canonical_scope: str
    access_mode: PathAccessMode
    override_policy_id: str | None
    state: Literal["ACTIVE", "RELEASED"]
    created_at_ms: int
    released_at_ms: int | None = None


def compute_renew_interval_ms(ttl_seconds: int) -> int:
    """Compute lease renewal cadence as ttl/3 in milliseconds (minimum 1ms)."""
    if ttl_seconds < 1:
        raise ValueError("ttl_seconds must be at least 1")
    return max(1, (ttl_seconds * 1000) // 3)


def compute_lease_expiry_ms(now_ms: int, ttl_seconds: int) -> int:
    """Compute lease expiration epoch timestamp in milliseconds."""
    if ttl_seconds < 1:
        raise ValueError("ttl_seconds must be at least 1")
    return now_ms + (ttl_seconds * 1000)


def is_lease_expired(lease: LeaseRecord, *, now_ms: int) -> bool:
    """Return True if lease has passed its TTL deadline or is no longer active."""
    if lease.state in {LeaseState.EXPIRED, LeaseState.RELEASED}:
        return True
    return now_ms >= lease.expires_at_ms


def assert_lease_fenced(
    lease: LeaseRecord | None,
    *,
    expected_lease_id: str,
    expected_generation: int,
    now_ms: int,
) -> LeaseRecord:
    """Verify lease is ACTIVE, unexpired, and matches expected lease ID and generation."""
    if lease is None:
        raise StateConflictError(
            "Lease fencing violation: lease not found",
            code="LEASE_FENCING_VIOLATION",
            details={
                "expectedLeaseId": expected_lease_id,
                "expectedGeneration": expected_generation,
            },
        )
    if (
        lease.id != expected_lease_id
        or lease.state is not LeaseState.ACTIVE
        or lease.generation != expected_generation
        or now_ms >= lease.expires_at_ms
    ):
        raise StateConflictError(
            "Lease fencing violation: lease is stale, expired, or inactive",
            code="LEASE_FENCING_VIOLATION",
            details={
                "expectedLeaseId": expected_lease_id,
                "actualLeaseId": lease.id,
                "expectedGeneration": expected_generation,
                "actualGeneration": lease.generation,
                "state": lease.state.value,
                "expiresAtMs": lease.expires_at_ms,
                "nowMs": now_ms,
            },
        )
    return lease
