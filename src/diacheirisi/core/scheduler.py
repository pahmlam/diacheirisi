"""Pure event-driven scheduler admission, cap accounting, and priority ordering (§9.3)."""

from dataclasses import dataclass
from typing import Literal

from diacheirisi.core.budget import BudgetLedgerRecord, evaluate_budget_admission
from diacheirisi.core.path_scope import scopes_overlap
from diacheirisi.schemas.enums import (
    BlockingReason,
    PathAccessMode,
    RunStatus,
    ScopeEnforcement,
    TaskStatus,
    WorkspaceMode,
)


@dataclass(frozen=True, slots=True)
class ActiveAttemptInfo:
    """Active or reconciling attempt tracked separately by execution kind."""

    attempt_id: str
    task_id: str
    project_id: str
    run_id: str
    profile_id: str
    kind: Literal["managed", "external", "supervisor", "native_child"]
    is_review: bool = False
    parent_thread_id: str | None = None


@dataclass(frozen=True, slots=True)
class ActivePathReservation:
    """Active path reservation restricting concurrent writers on a repository."""

    repo_identity: str
    canonical_scope: str
    access_mode: PathAccessMode
    run_id: str
    task_id: str


@dataclass(frozen=True, slots=True)
class SchedulerCandidateTask:
    """Task snapshot evaluated for scheduler admission and deterministic ordering."""

    task_id: str
    logical_key: str
    project_id: str
    project_trusted: bool
    repo_identity: str
    run_id: str
    run_status: RunStatus
    task_status: TaskStatus
    task_revision: int
    priority: int
    ready_at_ms: int
    profile_id: str
    profile_valid: bool = True
    profile_max_concurrent: int | None = None
    project_max_active: int | None = None
    run_max_active: int = 3
    workspace_mode: WorkspaceMode = WorkspaceMode.ISOLATED_WRITE
    write_paths: tuple[str, ...] = ()
    allow_scope_overlap_override: bool = False
    is_review_task: bool = False
    is_supervisor_task: bool = False
    has_active_or_reconciling_attempt: bool = False
    has_unmet_dependencies: bool = False
    manual_action_required: bool = False
    quota_exhausted: bool = False
    allow_write: bool = True
    runtime_sandbox_supported: bool = True
    scope_enforcement: ScopeEnforcement = ScopeEnforcement.VERIFY_AND_GATE
    native_delegation_allowed: bool = False
    native_delegation_limits_enforceable: bool = True
    budget_ledgers: tuple[BudgetLedgerRecord, ...] = ()


@dataclass(frozen=True, slots=True)
class SchedulerSnapshot:
    """Consistent scheduling snapshot across runtime, caps, reservations, and candidates."""

    now_ms: int
    emergency_stop_active: bool = False
    runtime_ready: bool = True
    account_ready: bool = True
    resource_pressure_ok: bool = True
    disk_critical: bool = False
    max_active_managed_attempts: int = 3
    max_active_per_project: int = 2
    max_supervisor_attempts: int = 1
    max_native_concurrent_threads_per_session: int = 2
    host_native_delegation_enabled: bool = False
    isolated_no_native_adapter_available: bool = True
    admission_headroom_percent: int = 10
    unknown_usage_tolerance: int = 0
    active_attempts: tuple[ActiveAttemptInfo, ...] = ()
    active_reservations: tuple[ActivePathReservation, ...] = ()
    candidates: tuple[SchedulerCandidateTask, ...] = ()


@dataclass(frozen=True, slots=True)
class CandidateAdmissionDecision:
    """Admission outcome and non-exclusive blocking reasons for a candidate task."""

    task_id: str
    admitted: bool
    blocking_reasons: tuple[BlockingReason, ...] = ()
    reason_detail: str | None = None


def compute_effective_priority(priority: int, *, ready_at_ms: int, now_ms: int) -> int:
    """Compute aging-adjusted priority so older READY tasks deterministically avoid starvation."""
    ready_age_seconds = max(0, now_ms - ready_at_ms) // 1000
    aging_bonus = min(50, ready_age_seconds // 60)
    return min(100, priority + aging_bonus)


def _has_reservation_conflict(
    candidate: SchedulerCandidateTask,
    reservations: tuple[ActivePathReservation, ...],
) -> bool:
    """Return True if a writer candidate conflicts with active write/integration reservations."""
    if candidate.workspace_mode is not WorkspaceMode.ISOLATED_WRITE:
        return False

    repo_reservations = [r for r in reservations if r.repo_identity == candidate.repo_identity]
    for res in repo_reservations:
        if res.access_mode is PathAccessMode.EXCLUSIVE_INTEGRATION:
            return True

    if candidate.allow_scope_overlap_override:
        return False

    active_write_scopes = [
        res.canonical_scope for res in repo_reservations if res.access_mode is PathAccessMode.WRITE
    ]
    if not active_write_scopes or not candidate.write_paths:
        return False
    return scopes_overlap(candidate.write_paths, active_write_scopes)


def _has_pending_review_candidate(snapshot: SchedulerSnapshot) -> bool:
    """Return True if a review task is queued and no managed review attempt is active."""
    if any(a.kind == "managed" and a.is_review for a in snapshot.active_attempts):
        return False
    return any(
        c.is_review_task
        and c.task_status is TaskStatus.READY
        and c.run_status is RunStatus.RUNNING
        and not c.has_unmet_dependencies
        for c in snapshot.candidates
    )


def evaluate_candidate_admission(
    snapshot: SchedulerSnapshot,
    candidate: SchedulerCandidateTask,
) -> CandidateAdmissionDecision:
    """Evaluate all blocking conditions and concurrency caps for a single candidate task."""
    reasons: list[BlockingReason] = []
    detail: str | None = None

    if snapshot.emergency_stop_active:
        reasons.append(BlockingReason.EMERGENCY_STOP)
    if candidate.run_status in {RunStatus.PAUSING, RunStatus.PAUSED}:
        reasons.append(BlockingReason.PAUSED)
    elif candidate.run_status is not RunStatus.RUNNING:
        reasons.append(BlockingReason.MANUAL_ACTION)
        detail = f"run_status_{candidate.run_status.value.lower()}"

    if not snapshot.runtime_ready:
        reasons.append(BlockingReason.RUNTIME_DEGRADED)
    if not snapshot.account_ready:
        reasons.append(BlockingReason.AUTH)
    if candidate.has_unmet_dependencies:
        reasons.append(BlockingReason.DEPENDENCY)

    if (
        candidate.has_active_or_reconciling_attempt
        or not candidate.profile_valid
        or not candidate.project_trusted
        or candidate.manual_action_required
        or (not candidate.allow_write and candidate.workspace_mode is WorkspaceMode.ISOLATED_WRITE)
    ):
        reasons.append(BlockingReason.MANUAL_ACTION)
        if (
            detail is None
            and not candidate.allow_write
            and candidate.workspace_mode is WorkspaceMode.ISOLATED_WRITE
        ):
            detail = "write_denied_by_policy"

    if (
        candidate.workspace_mode is WorkspaceMode.ISOLATED_WRITE
        and candidate.scope_enforcement is ScopeEnforcement.RUNTIME_ENFORCED
        and not candidate.runtime_sandbox_supported
    ):
        # Spec §7.3 / AC-20: fail closed when runtime-enforced isolation lacks sandbox support.
        if BlockingReason.RUNTIME_DEGRADED not in reasons:
            reasons.append(BlockingReason.RUNTIME_DEGRADED)
        detail = "runtime_sandbox_unsupported"

    if candidate.native_delegation_allowed and not candidate.native_delegation_limits_enforceable:
        # Spec §6.1 / AC-05: block native delegation when runtime cannot enforce concurrency caps.
        if BlockingReason.RUNTIME_DEGRADED not in reasons:
            reasons.append(BlockingReason.RUNTIME_DEGRADED)
        if detail is None:
            detail = "native_delegation_limits_unenforceable"

    if (
        not candidate.native_delegation_allowed
        and candidate.workspace_mode is WorkspaceMode.ISOLATED_WRITE
        and snapshot.host_native_delegation_enabled
        and not snapshot.isolated_no_native_adapter_available
    ):
        # P4_SPEC G-06: refuse non-native write tasks on a native-enabled host without isolation.
        if BlockingReason.RUNTIME_DEGRADED not in reasons:
            reasons.append(BlockingReason.RUNTIME_DEGRADED)
        if detail is None:
            detail = "native_delegation_isolation_required"

    if snapshot.disk_critical or not snapshot.resource_pressure_ok:
        reasons.append(BlockingReason.RESOURCE)
    if candidate.quota_exhausted:
        reasons.append(BlockingReason.QUOTA)

    budget_result = evaluate_budget_admission(
        candidate.budget_ledgers,
        admission_headroom_percent=snapshot.admission_headroom_percent,
        unknown_usage_tolerance=snapshot.unknown_usage_tolerance,
    )
    if not budget_result.allowed:
        reasons.append(BlockingReason.BUDGET)
        if detail is None:
            detail = budget_result.reason_code

    if _has_reservation_conflict(candidate, snapshot.active_reservations):
        reasons.append(BlockingReason.SCOPE_CONFLICT)

    if reasons or candidate.task_status is not TaskStatus.READY:
        return CandidateAdmissionDecision(
            task_id=candidate.task_id,
            admitted=False,
            blocking_reasons=tuple(reasons),
            reason_detail=detail,
        )

    # Separate accounting: external, supervisor, and native_child never pollute managed cap.
    managed_attempts = [a for a in snapshot.active_attempts if a.kind == "managed"]
    supervisor_attempts = [a for a in snapshot.active_attempts if a.kind == "supervisor"]

    if candidate.is_supervisor_task:
        if len(supervisor_attempts) >= snapshot.max_supervisor_attempts:
            return CandidateAdmissionDecision(
                task_id=candidate.task_id,
                admitted=False,
                reason_detail="supervisor_cap_reached",
            )
        return CandidateAdmissionDecision(task_id=candidate.task_id, admitted=True)

    effective_global_cap = snapshot.max_active_managed_attempts
    if (
        not candidate.is_review_task
        and snapshot.max_active_managed_attempts >= 2
        and _has_pending_review_candidate(snapshot)
    ):
        # Spec §9.3: reserve one worker slot for queued independent review without blocking idle.
        effective_global_cap = max(1, snapshot.max_active_managed_attempts - 1)

    if len(managed_attempts) >= effective_global_cap:
        return CandidateAdmissionDecision(
            task_id=candidate.task_id,
            admitted=False,
            reason_detail="global_worker_cap_reached",
        )

    project_cap = (
        min(snapshot.max_active_per_project, candidate.project_max_active)
        if candidate.project_max_active is not None
        else snapshot.max_active_per_project
    )
    project_active = sum(1 for a in managed_attempts if a.project_id == candidate.project_id)
    if project_active >= project_cap:
        return CandidateAdmissionDecision(
            task_id=candidate.task_id,
            admitted=False,
            reason_detail="project_cap_reached",
        )

    run_active = sum(1 for a in managed_attempts if a.run_id == candidate.run_id)
    if run_active >= candidate.run_max_active:
        return CandidateAdmissionDecision(
            task_id=candidate.task_id,
            admitted=False,
            reason_detail="run_cap_reached",
        )

    if candidate.profile_max_concurrent is not None:
        profile_active = sum(1 for a in managed_attempts if a.profile_id == candidate.profile_id)
        if profile_active >= candidate.profile_max_concurrent:
            return CandidateAdmissionDecision(
                task_id=candidate.task_id,
                admitted=False,
                reason_detail="profile_cap_reached",
            )

    return CandidateAdmissionDecision(task_id=candidate.task_id, admitted=True)


def can_admit_native_child(
    active_attempts: tuple[ActiveAttemptInfo, ...],
    *,
    parent_thread_id: str,
    max_concurrent_per_session: int,
) -> bool:
    """Return True if a parent thread can spawn another native child within session cap."""
    active_for_parent = sum(
        1
        for attempt in active_attempts
        if attempt.kind == "native_child" and attempt.parent_thread_id == parent_thread_id
    )
    return active_for_parent < max_concurrent_per_session


def select_next_candidates(snapshot: SchedulerSnapshot) -> tuple[SchedulerCandidateTask, ...]:
    """Deterministically order and admit READY tasks within all caps and write locks."""
    project_counts: dict[str, int] = {}
    for active in snapshot.active_attempts:
        if active.kind == "managed":
            project_counts[active.project_id] = project_counts.get(active.project_id, 0) + 1

    ready_candidates = [c for c in snapshot.candidates if c.task_status is TaskStatus.READY]
    ordered = sorted(
        ready_candidates,
        key=lambda c: (
            -compute_effective_priority(
                c.priority, ready_at_ms=c.ready_at_ms, now_ms=snapshot.now_ms
            ),
            c.ready_at_ms,
            project_counts.get(c.project_id, 0),
            c.run_id,
            c.logical_key,
            c.task_id,
        ),
    )

    projected_attempts = list(snapshot.active_attempts)
    projected_reservations = list(snapshot.active_reservations)
    admitted: list[SchedulerCandidateTask] = []

    for candidate in ordered:
        projected_snapshot = SchedulerSnapshot(
            now_ms=snapshot.now_ms,
            emergency_stop_active=snapshot.emergency_stop_active,
            runtime_ready=snapshot.runtime_ready,
            account_ready=snapshot.account_ready,
            resource_pressure_ok=snapshot.resource_pressure_ok,
            disk_critical=snapshot.disk_critical,
            max_active_managed_attempts=snapshot.max_active_managed_attempts,
            max_active_per_project=snapshot.max_active_per_project,
            max_supervisor_attempts=snapshot.max_supervisor_attempts,
            max_native_concurrent_threads_per_session=(
                snapshot.max_native_concurrent_threads_per_session
            ),
            host_native_delegation_enabled=snapshot.host_native_delegation_enabled,
            isolated_no_native_adapter_available=snapshot.isolated_no_native_adapter_available,
            admission_headroom_percent=snapshot.admission_headroom_percent,
            unknown_usage_tolerance=snapshot.unknown_usage_tolerance,
            active_attempts=tuple(projected_attempts),
            active_reservations=tuple(projected_reservations),
            candidates=snapshot.candidates,
        )
        decision = evaluate_candidate_admission(projected_snapshot, candidate)
        if not decision.admitted:
            continue

        admitted.append(candidate)
        projected_attempts.append(
            ActiveAttemptInfo(
                attempt_id=f"projected:{candidate.task_id}",
                task_id=candidate.task_id,
                project_id=candidate.project_id,
                run_id=candidate.run_id,
                profile_id=candidate.profile_id,
                kind="supervisor" if candidate.is_supervisor_task else "managed",
                is_review=candidate.is_review_task,
            )
        )
        if candidate.workspace_mode is WorkspaceMode.ISOLATED_WRITE:
            for scope in candidate.write_paths:
                projected_reservations.append(
                    ActivePathReservation(
                        repo_identity=candidate.repo_identity,
                        canonical_scope=scope,
                        access_mode=PathAccessMode.WRITE,
                        run_id=candidate.run_id,
                        task_id=candidate.task_id,
                    )
                )

    return tuple(admitted)
