"""Pure blocking-reason set derivation for tasks and workflow runs (Spec §9.3)."""

from dataclasses import dataclass

from diacheirisi.schemas.enums import BlockingReason, RunStatus, TaskStatus

_BLOCKING_ORDER: tuple[BlockingReason, ...] = (
    BlockingReason.EMERGENCY_STOP,
    BlockingReason.PAUSED,
    BlockingReason.AUTH,
    BlockingReason.RUNTIME_DEGRADED,
    BlockingReason.QUOTA,
    BlockingReason.RESOURCE,
    BlockingReason.BUDGET,
    BlockingReason.INTEGRATION_CONFLICT,
    BlockingReason.SCOPE_CONFLICT,
    BlockingReason.SNAPSHOT_PENDING,
    BlockingReason.DEPENDENCY,
    BlockingReason.APPROVAL_PENDING,
    BlockingReason.INPUT_PENDING,
    BlockingReason.MANUAL_ACTION,
)


@dataclass(frozen=True, slots=True)
class TaskBlockingFacts:
    """Observed facts used to compute the non-exclusive blocking reasons of a task."""

    status: TaskStatus
    has_unmet_dependencies: bool = False
    awaiting_snapshot: bool = False
    pending_approval_count: int = 0
    pending_input_count: int = 0
    quota_exhausted: bool = False
    auth_required: bool = False
    resource_exhausted: bool = False
    scope_conflict: bool = False
    integration_conflict: bool = False
    budget_exhausted: bool = False
    run_paused: bool = False
    emergency_stop_active: bool = False
    requires_manual_action: bool = False
    runtime_degraded: bool = False


@dataclass(frozen=True, slots=True)
class RunBlockingFacts:
    """Observed facts used to compute the non-exclusive blocking reasons of a workflow run."""

    status: RunStatus
    task_reasons: tuple[frozenset[BlockingReason], ...] = ()
    quota_exhausted: bool = False
    auth_required: bool = False
    resource_exhausted: bool = False
    integration_conflict: bool = False
    budget_exhausted: bool = False
    emergency_stop_active: bool = False
    requires_manual_action: bool = False
    runtime_degraded: bool = False


def _order_reasons(reasons: set[BlockingReason]) -> tuple[BlockingReason, ...]:
    """Return blocking reasons in deterministic canonical display order."""
    return tuple(reason for reason in _BLOCKING_ORDER if reason in reasons)


def derive_task_blocking_reasons(facts: TaskBlockingFacts) -> tuple[BlockingReason, ...]:
    """Compute the full set of active blocking reasons for a task (never a single state)."""
    # Spec §9.3: terminal or skipped tasks do not carry active blocking reasons.
    if facts.status in {
        TaskStatus.COMPLETED,
        TaskStatus.SKIPPED,
        TaskStatus.CANCELLED,
        TaskStatus.FAILED,
    }:
        return ()

    reasons: set[BlockingReason] = set()
    if facts.has_unmet_dependencies or facts.status is TaskStatus.STALE:
        reasons.add(BlockingReason.DEPENDENCY)
    if facts.awaiting_snapshot:
        reasons.add(BlockingReason.SNAPSHOT_PENDING)
    if facts.pending_approval_count > 0:
        reasons.add(BlockingReason.APPROVAL_PENDING)
    if facts.pending_input_count > 0:
        reasons.add(BlockingReason.INPUT_PENDING)
    if facts.quota_exhausted:
        reasons.add(BlockingReason.QUOTA)
    if facts.auth_required:
        reasons.add(BlockingReason.AUTH)
    if facts.resource_exhausted:
        reasons.add(BlockingReason.RESOURCE)
    if facts.scope_conflict:
        reasons.add(BlockingReason.SCOPE_CONFLICT)
    if facts.integration_conflict:
        reasons.add(BlockingReason.INTEGRATION_CONFLICT)
    if facts.budget_exhausted:
        reasons.add(BlockingReason.BUDGET)
    if facts.run_paused:
        reasons.add(BlockingReason.PAUSED)
    if facts.emergency_stop_active:
        reasons.add(BlockingReason.EMERGENCY_STOP)
    if facts.requires_manual_action or facts.status is TaskStatus.AWAITING_ACCEPTANCE:
        reasons.add(BlockingReason.MANUAL_ACTION)
    if facts.runtime_degraded:
        reasons.add(BlockingReason.RUNTIME_DEGRADED)
    return _order_reasons(reasons)


def derive_run_blocking_reasons(facts: RunBlockingFacts) -> tuple[BlockingReason, ...]:
    """Compute the full set of active blocking reasons for a workflow run."""
    if facts.status in {RunStatus.COMPLETED, RunStatus.CANCELLED, RunStatus.FAILED}:
        return ()

    reasons: set[BlockingReason] = set()
    for child in facts.task_reasons:
        reasons.update(child)

    if facts.status in {RunStatus.PAUSING, RunStatus.PAUSED}:
        reasons.add(BlockingReason.PAUSED)
    if facts.status in {RunStatus.AWAITING_PLAN_APPROVAL, RunStatus.AWAITING_ACCEPTANCE}:
        reasons.add(BlockingReason.MANUAL_ACTION)
    if facts.quota_exhausted:
        reasons.add(BlockingReason.QUOTA)
    if facts.auth_required:
        reasons.add(BlockingReason.AUTH)
    if facts.resource_exhausted:
        reasons.add(BlockingReason.RESOURCE)
    if facts.integration_conflict:
        reasons.add(BlockingReason.INTEGRATION_CONFLICT)
    if facts.budget_exhausted:
        reasons.add(BlockingReason.BUDGET)
    if facts.emergency_stop_active:
        reasons.add(BlockingReason.EMERGENCY_STOP)
    if facts.requires_manual_action:
        reasons.add(BlockingReason.MANUAL_ACTION)
    if facts.runtime_degraded:
        reasons.add(BlockingReason.RUNTIME_DEGRADED)
    return _order_reasons(reasons)
