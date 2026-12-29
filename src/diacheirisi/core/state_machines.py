"""Exhaustive match-based state transition validators backed by transition tables (Spec §9.4)."""

from typing import assert_never

from diacheirisi.core._state_tables import (
    APPROVAL_TRANSITIONS,
    ATTEMPT_TRANSITIONS,
    CANDIDATE_TRANSITIONS,
    LEASE_TRANSITIONS,
    RUN_TRANSITIONS,
    SNAPSHOT_TRANSITIONS,
    TASK_TRANSITIONS,
    TURN_TRANSITIONS,
    WORKSPACE_TRANSITIONS,
)
from diacheirisi.schemas.enums import (
    ApprovalState,
    AttemptState,
    IntegrationCandidateStatus,
    IntegrationSnapshotState,
    LeaseState,
    RunStatus,
    TaskStatus,
    TurnStatus,
    WorkspaceState,
)
from diacheirisi.schemas.errors import StateConflictError

__all__ = [
    "APPROVAL_TRANSITIONS",
    "ATTEMPT_TRANSITIONS",
    "CANDIDATE_TRANSITIONS",
    "LEASE_TRANSITIONS",
    "RUN_TRANSITIONS",
    "SNAPSHOT_TRANSITIONS",
    "TASK_TRANSITIONS",
    "TURN_TRANSITIONS",
    "WORKSPACE_TRANSITIONS",
    "transition_approval",
    "transition_attempt",
    "transition_candidate",
    "transition_lease",
    "transition_run",
    "transition_snapshot",
    "transition_task",
    "transition_turn",
    "transition_workspace",
]


def _raise_illegal(entity: str, current: str, target: str) -> StateConflictError:
    """Build a structured StateConflictError for an illegal state machine transition."""
    return StateConflictError(
        f"Illegal {entity} transition from {current} to {target}",
        details={"entity": entity, "currentState": current, "targetState": target},
    )


def transition_run(current: RunStatus, target: RunStatus) -> RunStatus:
    """Validate and perform a workflow run state transition."""
    match current:
        case (
            RunStatus.DRAFT
            | RunStatus.AWAITING_PLAN_APPROVAL
            | RunStatus.RUNNING
            | RunStatus.PAUSING
            | RunStatus.PAUSED
            | RunStatus.RECONCILING
            | RunStatus.AWAITING_ACCEPTANCE
            | RunStatus.CANCELLING
            | RunStatus.COMPLETED
            | RunStatus.CANCELLED
            | RunStatus.FAILED
        ):
            if target not in RUN_TRANSITIONS[current]:
                raise _raise_illegal("run", current.value, target.value)
            return target
        case _ as unreachable:
            assert_never(unreachable)


def transition_task(current: TaskStatus, target: TaskStatus) -> TaskStatus:
    """Validate and perform a task state transition."""
    match current:
        case (
            TaskStatus.PENDING
            | TaskStatus.READY
            | TaskStatus.RESERVED
            | TaskStatus.RUNNING
            | TaskStatus.VALIDATING
            | TaskStatus.REVIEWING
            | TaskStatus.AWAITING_ACCEPTANCE
            | TaskStatus.COMPLETED
            | TaskStatus.RETRY_WAIT
            | TaskStatus.RECONCILING
            | TaskStatus.STALE
            | TaskStatus.SKIPPED
            | TaskStatus.CANCELLING
            | TaskStatus.CANCELLED
            | TaskStatus.FAILED
        ):
            if target not in TASK_TRANSITIONS[current]:
                raise _raise_illegal("task", current.value, target.value)
            return target
        case _ as unreachable:
            assert_never(unreachable)


def transition_attempt(current: AttemptState, target: AttemptState) -> AttemptState:
    """Validate and perform an attempt state transition."""
    match current:
        case (
            AttemptState.CREATED
            | AttemptState.DISPATCHING
            | AttemptState.ACTIVE
            | AttemptState.STOP_REQUESTED
            | AttemptState.EXECUTION_ENDED
            | AttemptState.VALIDATED
            | AttemptState.ACCEPTED
            | AttemptState.RECONCILING
            | AttemptState.FAILED
            | AttemptState.CANCELLED
            | AttemptState.QUARANTINED
        ):
            if target not in ATTEMPT_TRANSITIONS[current]:
                raise _raise_illegal("attempt", current.value, target.value)
            return target
        case _ as unreachable:
            assert_never(unreachable)


def transition_turn(current: TurnStatus, target: TurnStatus) -> TurnStatus:
    """Validate and perform a turn state transition."""
    match current:
        case (
            TurnStatus.START_REQUESTED
            | TurnStatus.IN_PROGRESS
            | TurnStatus.INTERRUPT_REQUESTED
            | TurnStatus.COMPLETED
            | TurnStatus.FAILED
            | TurnStatus.INTERRUPTED
            | TurnStatus.UNKNOWN
        ):
            if target not in TURN_TRANSITIONS[current]:
                raise _raise_illegal("turn", current.value, target.value)
            return target
        case _ as unreachable:
            assert_never(unreachable)


def transition_approval(current: ApprovalState, target: ApprovalState) -> ApprovalState:
    """Validate and perform an approval state transition."""
    match current:
        case (
            ApprovalState.PENDING
            | ApprovalState.DECISION_RECORDED
            | ApprovalState.SENT
            | ApprovalState.RESOLVED
            | ApprovalState.EXPIRED
            | ApprovalState.CANCELLED
            | ApprovalState.UNKNOWN
        ):
            if target not in APPROVAL_TRANSITIONS[current]:
                raise _raise_illegal("approval", current.value, target.value)
            return target
        case _ as unreachable:
            assert_never(unreachable)


def transition_workspace(current: WorkspaceState, target: WorkspaceState) -> WorkspaceState:
    """Validate and perform a workspace state transition."""
    match current:
        case (
            WorkspaceState.ALLOCATING
            | WorkspaceState.READY
            | WorkspaceState.IN_USE
            | WorkspaceState.CANDIDATE
            | WorkspaceState.INTEGRATED
            | WorkspaceState.CLEANUP_PENDING
            | WorkspaceState.REMOVED
            | WorkspaceState.DIRTY
            | WorkspaceState.QUARANTINED
        ):
            if target not in WORKSPACE_TRANSITIONS[current]:
                raise _raise_illegal("workspace", current.value, target.value)
            return target
        case _ as unreachable:
            assert_never(unreachable)


def transition_lease(current: LeaseState, target: LeaseState) -> LeaseState:
    """Validate and perform a generation-fenced lease state transition."""
    match current:
        case LeaseState.ACTIVE | LeaseState.RECONCILING | LeaseState.EXPIRED | LeaseState.RELEASED:
            if target not in LEASE_TRANSITIONS[current]:
                raise _raise_illegal("lease", current.value, target.value)
            return target
        case _ as unreachable:
            assert_never(unreachable)


def transition_candidate(
    current: IntegrationCandidateStatus, target: IntegrationCandidateStatus
) -> IntegrationCandidateStatus:
    """Validate and perform an integration candidate state transition."""
    match current:
        case (
            IntegrationCandidateStatus.BUILDING
            | IntegrationCandidateStatus.READY
            | IntegrationCandidateStatus.STALE
            | IntegrationCandidateStatus.CONFLICT
            | IntegrationCandidateStatus.ACCEPTED
            | IntegrationCandidateStatus.APPLIED
            | IntegrationCandidateStatus.REJECTED
        ):
            if target not in CANDIDATE_TRANSITIONS[current]:
                raise _raise_illegal("candidate", current.value, target.value)
            return target
        case _ as unreachable:
            assert_never(unreachable)


def transition_snapshot(
    current: IntegrationSnapshotState, target: IntegrationSnapshotState
) -> IntegrationSnapshotState:
    """Validate and perform an integration snapshot state transition."""
    match current:
        case (
            IntegrationSnapshotState.BUILDING
            | IntegrationSnapshotState.READY
            | IntegrationSnapshotState.FAILED
            | IntegrationSnapshotState.CONFLICT
            | IntegrationSnapshotState.STALE
        ):
            if target not in SNAPSHOT_TRANSITIONS[current]:
                raise _raise_illegal("snapshot", current.value, target.value)
            return target
        case _ as unreachable:
            assert_never(unreachable)
