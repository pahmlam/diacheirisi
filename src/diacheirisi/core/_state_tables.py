"""Data-driven transition tables for all Diacheirisi lifecycle state machines (Spec §9.4)."""

from diacheirisi.schemas.enums import (
    AlertState,
    ApprovalState,
    AttemptState,
    IntegrationCandidateStatus,
    IntegrationSnapshotState,
    LeaseState,
    RecommendationStatus,
    RunStatus,
    TaskStatus,
    TurnStatus,
    WorkspaceState,
)

RUN_TRANSITIONS: dict[RunStatus, frozenset[RunStatus]] = {
    RunStatus.DRAFT: frozenset({RunStatus.AWAITING_PLAN_APPROVAL, RunStatus.CANCELLING}),
    RunStatus.AWAITING_PLAN_APPROVAL: frozenset(
        {RunStatus.RUNNING, RunStatus.DRAFT, RunStatus.CANCELLING}
    ),
    RunStatus.RUNNING: frozenset(
        {
            RunStatus.PAUSING,
            RunStatus.RECONCILING,
            RunStatus.AWAITING_ACCEPTANCE,
            RunStatus.FAILED,
            RunStatus.CANCELLING,
        }
    ),
    RunStatus.PAUSING: frozenset({RunStatus.PAUSED, RunStatus.RECONCILING, RunStatus.CANCELLING}),
    RunStatus.PAUSED: frozenset({RunStatus.RUNNING, RunStatus.RECONCILING, RunStatus.CANCELLING}),
    RunStatus.RECONCILING: frozenset(
        {RunStatus.RUNNING, RunStatus.PAUSED, RunStatus.FAILED, RunStatus.CANCELLING}
    ),
    RunStatus.AWAITING_ACCEPTANCE: frozenset(
        {RunStatus.COMPLETED, RunStatus.RUNNING, RunStatus.CANCELLING}
    ),
    RunStatus.CANCELLING: frozenset({RunStatus.CANCELLED}),
    RunStatus.COMPLETED: frozenset(),
    RunStatus.CANCELLED: frozenset(),
    RunStatus.FAILED: frozenset(),
}

TASK_TRANSITIONS: dict[TaskStatus, frozenset[TaskStatus]] = {
    TaskStatus.PENDING: frozenset({TaskStatus.READY, TaskStatus.SKIPPED, TaskStatus.CANCELLING}),
    TaskStatus.READY: frozenset(
        {TaskStatus.RESERVED, TaskStatus.PENDING, TaskStatus.STALE, TaskStatus.CANCELLING}
    ),
    TaskStatus.RESERVED: frozenset(
        {TaskStatus.RUNNING, TaskStatus.RECONCILING, TaskStatus.CANCELLING}
    ),
    TaskStatus.RUNNING: frozenset(
        {
            TaskStatus.VALIDATING,
            TaskStatus.RETRY_WAIT,
            TaskStatus.RECONCILING,
            TaskStatus.CANCELLING,
        }
    ),
    # Spec §9.5: follow-up turn re-activates an idle task in VALIDATING on the same attempt.
    TaskStatus.VALIDATING: frozenset(
        {
            TaskStatus.RUNNING,
            TaskStatus.REVIEWING,
            TaskStatus.RETRY_WAIT,
            TaskStatus.STALE,
            TaskStatus.CANCELLING,
        }
    ),
    TaskStatus.REVIEWING: frozenset(
        {
            TaskStatus.AWAITING_ACCEPTANCE,
            TaskStatus.RETRY_WAIT,
            TaskStatus.STALE,
            TaskStatus.CANCELLING,
        }
    ),
    TaskStatus.AWAITING_ACCEPTANCE: frozenset(
        {TaskStatus.COMPLETED, TaskStatus.RETRY_WAIT, TaskStatus.STALE, TaskStatus.CANCELLING}
    ),
    # Spec §9.4: a COMPLETED task only transitions to STALE if upstream inputs/baseline change.
    TaskStatus.COMPLETED: frozenset({TaskStatus.STALE}),
    TaskStatus.RETRY_WAIT: frozenset(
        {TaskStatus.READY, TaskStatus.STALE, TaskStatus.FAILED, TaskStatus.CANCELLING}
    ),
    TaskStatus.RECONCILING: frozenset(
        {
            TaskStatus.RUNNING,
            TaskStatus.VALIDATING,
            TaskStatus.RETRY_WAIT,
            TaskStatus.FAILED,
            TaskStatus.CANCELLING,
        }
    ),
    TaskStatus.STALE: frozenset({TaskStatus.READY, TaskStatus.PENDING, TaskStatus.CANCELLING}),
    TaskStatus.CANCELLING: frozenset({TaskStatus.CANCELLED}),
    TaskStatus.SKIPPED: frozenset(),
    TaskStatus.CANCELLED: frozenset(),
    TaskStatus.FAILED: frozenset(),
}

ATTEMPT_TRANSITIONS: dict[AttemptState, frozenset[AttemptState]] = {
    AttemptState.CREATED: frozenset(
        {AttemptState.DISPATCHING, AttemptState.CANCELLED, AttemptState.FAILED}
    ),
    AttemptState.DISPATCHING: frozenset(
        {
            AttemptState.ACTIVE,
            AttemptState.STOP_REQUESTED,
            AttemptState.RECONCILING,
            AttemptState.FAILED,
            AttemptState.CANCELLED,
            AttemptState.QUARANTINED,
        }
    ),
    AttemptState.ACTIVE: frozenset(
        {
            AttemptState.STOP_REQUESTED,
            AttemptState.EXECUTION_ENDED,
            AttemptState.RECONCILING,
            AttemptState.FAILED,
            AttemptState.CANCELLED,
            AttemptState.QUARANTINED,
        }
    ),
    AttemptState.STOP_REQUESTED: frozenset(
        {
            AttemptState.EXECUTION_ENDED,
            AttemptState.RECONCILING,
            AttemptState.FAILED,
            AttemptState.CANCELLED,
            AttemptState.QUARANTINED,
        }
    ),
    # Spec §9.5: follow-up turn on the same bound thread transitions EXECUTION_ENDED -> ACTIVE.
    AttemptState.EXECUTION_ENDED: frozenset(
        {
            AttemptState.ACTIVE,
            AttemptState.VALIDATED,
            AttemptState.FAILED,
            AttemptState.CANCELLED,
            AttemptState.QUARANTINED,
        }
    ),
    AttemptState.VALIDATED: frozenset(
        {AttemptState.ACCEPTED, AttemptState.FAILED, AttemptState.QUARANTINED}
    ),
    AttemptState.RECONCILING: frozenset(
        {
            AttemptState.ACTIVE,
            AttemptState.EXECUTION_ENDED,
            AttemptState.FAILED,
            AttemptState.CANCELLED,
            AttemptState.QUARANTINED,
        }
    ),
    AttemptState.QUARANTINED: frozenset({AttemptState.CANCELLED, AttemptState.FAILED}),
    AttemptState.ACCEPTED: frozenset(),
    AttemptState.FAILED: frozenset(),
    AttemptState.CANCELLED: frozenset(),
}

TURN_TRANSITIONS: dict[TurnStatus, frozenset[TurnStatus]] = {
    TurnStatus.START_REQUESTED: frozenset(
        {
            TurnStatus.IN_PROGRESS,
            TurnStatus.INTERRUPT_REQUESTED,
            TurnStatus.COMPLETED,
            TurnStatus.FAILED,
            TurnStatus.INTERRUPTED,
            TurnStatus.UNKNOWN,
        }
    ),
    TurnStatus.IN_PROGRESS: frozenset(
        {
            TurnStatus.INTERRUPT_REQUESTED,
            TurnStatus.COMPLETED,
            TurnStatus.FAILED,
            TurnStatus.INTERRUPTED,
            TurnStatus.UNKNOWN,
        }
    ),
    TurnStatus.INTERRUPT_REQUESTED: frozenset(
        {
            TurnStatus.COMPLETED,
            TurnStatus.FAILED,
            TurnStatus.INTERRUPTED,
            TurnStatus.UNKNOWN,
        }
    ),
    TurnStatus.UNKNOWN: frozenset(
        {
            TurnStatus.IN_PROGRESS,
            TurnStatus.COMPLETED,
            TurnStatus.FAILED,
            TurnStatus.INTERRUPTED,
        }
    ),
    TurnStatus.COMPLETED: frozenset(),
    TurnStatus.FAILED: frozenset(),
    TurnStatus.INTERRUPTED: frozenset(),
}

APPROVAL_TRANSITIONS: dict[ApprovalState, frozenset[ApprovalState]] = {
    ApprovalState.PENDING: frozenset(
        {
            ApprovalState.DECISION_RECORDED,
            ApprovalState.EXPIRED,
            ApprovalState.CANCELLED,
            ApprovalState.UNKNOWN,
        }
    ),
    ApprovalState.DECISION_RECORDED: frozenset(
        {
            ApprovalState.SENT,
            ApprovalState.EXPIRED,
            ApprovalState.CANCELLED,
            ApprovalState.UNKNOWN,
        }
    ),
    ApprovalState.SENT: frozenset(
        {
            ApprovalState.RESOLVED,
            ApprovalState.EXPIRED,
            ApprovalState.CANCELLED,
            ApprovalState.UNKNOWN,
        }
    ),
    ApprovalState.UNKNOWN: frozenset(
        {ApprovalState.RESOLVED, ApprovalState.EXPIRED, ApprovalState.CANCELLED}
    ),
    ApprovalState.RESOLVED: frozenset(),
    ApprovalState.EXPIRED: frozenset(),
    ApprovalState.CANCELLED: frozenset(),
}

WORKSPACE_TRANSITIONS: dict[WorkspaceState, frozenset[WorkspaceState]] = {
    WorkspaceState.ALLOCATING: frozenset(
        {
            WorkspaceState.READY,
            WorkspaceState.QUARANTINED,
            WorkspaceState.CLEANUP_PENDING,
            WorkspaceState.REMOVED,
        }
    ),
    WorkspaceState.READY: frozenset(
        {
            WorkspaceState.IN_USE,
            WorkspaceState.DIRTY,
            WorkspaceState.QUARANTINED,
            WorkspaceState.CLEANUP_PENDING,
        }
    ),
    WorkspaceState.IN_USE: frozenset(
        {
            WorkspaceState.CANDIDATE,
            WorkspaceState.DIRTY,
            WorkspaceState.QUARANTINED,
            WorkspaceState.CLEANUP_PENDING,
        }
    ),
    WorkspaceState.CANDIDATE: frozenset(
        {
            WorkspaceState.INTEGRATED,
            WorkspaceState.DIRTY,
            WorkspaceState.QUARANTINED,
            WorkspaceState.CLEANUP_PENDING,
        }
    ),
    WorkspaceState.INTEGRATED: frozenset(
        {WorkspaceState.CLEANUP_PENDING, WorkspaceState.QUARANTINED}
    ),
    WorkspaceState.DIRTY: frozenset(
        {WorkspaceState.CANDIDATE, WorkspaceState.CLEANUP_PENDING, WorkspaceState.QUARANTINED}
    ),
    WorkspaceState.QUARANTINED: frozenset({WorkspaceState.CLEANUP_PENDING}),
    WorkspaceState.CLEANUP_PENDING: frozenset({WorkspaceState.REMOVED, WorkspaceState.QUARANTINED}),
    WorkspaceState.REMOVED: frozenset(),
}

LEASE_TRANSITIONS: dict[LeaseState, frozenset[LeaseState]] = {
    LeaseState.ACTIVE: frozenset({LeaseState.RECONCILING, LeaseState.EXPIRED, LeaseState.RELEASED}),
    LeaseState.RECONCILING: frozenset({LeaseState.RELEASED, LeaseState.EXPIRED}),
    LeaseState.EXPIRED: frozenset({LeaseState.RELEASED}),
    LeaseState.RELEASED: frozenset(),
}

CANDIDATE_TRANSITIONS: dict[IntegrationCandidateStatus, frozenset[IntegrationCandidateStatus]] = {
    IntegrationCandidateStatus.BUILDING: frozenset(
        {
            IntegrationCandidateStatus.READY,
            IntegrationCandidateStatus.CONFLICT,
            IntegrationCandidateStatus.REJECTED,
        }
    ),
    IntegrationCandidateStatus.READY: frozenset(
        {
            IntegrationCandidateStatus.STALE,
            IntegrationCandidateStatus.ACCEPTED,
            IntegrationCandidateStatus.REJECTED,
        }
    ),
    IntegrationCandidateStatus.CONFLICT: frozenset(
        {IntegrationCandidateStatus.STALE, IntegrationCandidateStatus.REJECTED}
    ),
    IntegrationCandidateStatus.STALE: frozenset({IntegrationCandidateStatus.REJECTED}),
    IntegrationCandidateStatus.ACCEPTED: frozenset(
        {IntegrationCandidateStatus.APPLIED, IntegrationCandidateStatus.STALE}
    ),
    IntegrationCandidateStatus.APPLIED: frozenset(),
    IntegrationCandidateStatus.REJECTED: frozenset(),
}

SNAPSHOT_TRANSITIONS: dict[IntegrationSnapshotState, frozenset[IntegrationSnapshotState]] = {
    IntegrationSnapshotState.BUILDING: frozenset(
        {
            IntegrationSnapshotState.READY,
            IntegrationSnapshotState.FAILED,
            IntegrationSnapshotState.CONFLICT,
            IntegrationSnapshotState.STALE,
        }
    ),
    IntegrationSnapshotState.READY: frozenset({IntegrationSnapshotState.STALE}),
    IntegrationSnapshotState.FAILED: frozenset({IntegrationSnapshotState.STALE}),
    IntegrationSnapshotState.CONFLICT: frozenset({IntegrationSnapshotState.STALE}),
    IntegrationSnapshotState.STALE: frozenset(),
}

ALERT_TRANSITIONS: dict[AlertState, frozenset[AlertState]] = {
    AlertState.OPEN: frozenset(
        {AlertState.ACKNOWLEDGED, AlertState.RESOLVED, AlertState.DISMISSED}
    ),
    AlertState.ACKNOWLEDGED: frozenset(
        {AlertState.RESOLVED, AlertState.DISMISSED, AlertState.OPEN}
    ),
    # Spec §13.3: recurring detections reopen previously resolved or dismissed alerts.
    AlertState.RESOLVED: frozenset({AlertState.OPEN}),
    AlertState.DISMISSED: frozenset({AlertState.OPEN}),
}

RECOMMENDATION_TRANSITIONS: dict[RecommendationStatus, frozenset[RecommendationStatus]] = {
    RecommendationStatus.PENDING: frozenset(
        {
            RecommendationStatus.APPROVED,
            RecommendationStatus.REJECTED,
            RecommendationStatus.STALE,
            RecommendationStatus.EXPIRED,
            RecommendationStatus.FAILED,
        }
    ),
    RecommendationStatus.APPROVED: frozenset(),
    RecommendationStatus.REJECTED: frozenset(),
    RecommendationStatus.STALE: frozenset(),
    RecommendationStatus.EXPIRED: frozenset(),
    RecommendationStatus.FAILED: frozenset(),
}
