"""Immutable input fact and output finding models for deterministic detectors."""

from dataclasses import dataclass
from typing import Literal

from diacheirisi.schemas.enums import AlertSeverity, DetectorKey


@dataclass(frozen=True, slots=True)
class CommandFailureFact:
    """Observed failed command execution within an attempt or gate."""

    target_ref: str
    command: str
    error_signature: str
    occurred_at_ms: int
    candidate_sha: str | None = None
    project_id: str | None = None
    run_id: str | None = None
    task_id: str | None = None
    attempt_id: str | None = None
    evidence_refs: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ActiveTurnProgressFact:
    """Live timing and blocking context for an active attempt turn."""

    attempt_id: str
    task_id: str
    run_id: str
    project_id: str
    turn_id: str
    last_progress_at_ms: int
    is_waiting_approval: bool = False
    is_waiting_input: bool = False
    active_command_started_at_ms: int | None = None
    active_command_label: str | None = None
    evidence_refs: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ScopeViolationFact:
    """Detected path write/modify violation outside task write scope or in denied paths."""

    target_ref: str
    path: str
    is_denied_path: bool = False
    project_id: str | None = None
    run_id: str | None = None
    task_id: str | None = None
    attempt_id: str | None = None
    evidence_refs: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class FileOverlapFact:
    """Detected reservation or candidate diff overlap across active tasks on a repo."""

    target_ref: str
    overlapping_paths: tuple[str, ...]
    project_id: str | None = None
    run_id: str | None = None
    task_id: str | None = None
    attempt_id: str | None = None
    evidence_refs: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class GateFailureFact:
    """Recorded gate failure against a specific candidate SHA."""

    target_ref: str
    gate_id: str
    candidate_sha: str
    project_id: str | None = None
    run_id: str | None = None
    task_id: str | None = None
    attempt_id: str | None = None
    evidence_refs: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class BudgetStatusFact:
    """Observed token usage relative to a scope's soft limit."""

    target_ref: str
    consumed_tokens: int
    unknown_tokens: int
    soft_limit: int | None
    warn_percent: int = 80
    project_id: str | None = None
    run_id: str | None = None
    task_id: str | None = None
    attempt_id: str | None = None
    evidence_refs: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class PendingApprovalFact:
    """Pending runtime approval request awaiting user resolution."""

    approval_id: str
    target_ref: str
    created_at_ms: int
    project_id: str | None = None
    run_id: str | None = None
    task_id: str | None = None
    attempt_id: str | None = None
    evidence_refs: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class UnexpectedChangeFact:
    """Unexpected external workspace, quarantine, or target divergence event."""

    target_ref: str
    reason: str
    project_id: str | None = None
    run_id: str | None = None
    task_id: str | None = None
    attempt_id: str | None = None
    evidence_refs: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class DetectorFacts:
    """Pure snapshot of runtime, workflow, resource, and event facts for detection."""

    now_ms: int
    runtime_healthy: bool = True
    runtime_disconnected_reason: str | None = None
    has_active_attempts: bool = False
    free_disk_bytes: int | None = None
    resource_pressure_high: bool = False
    resource_pressure_reason: str | None = None
    max_pending_approvals_per_run: int | None = None
    command_failures: tuple[CommandFailureFact, ...] = ()
    active_turns: tuple[ActiveTurnProgressFact, ...] = ()
    scope_violations: tuple[ScopeViolationFact, ...] = ()
    file_overlaps: tuple[FileOverlapFact, ...] = ()
    gate_failures: tuple[GateFailureFact, ...] = ()
    budgets: tuple[BudgetStatusFact, ...] = ()
    pending_approvals: tuple[PendingApprovalFact, ...] = ()
    unexpected_changes: tuple[UnexpectedChangeFact, ...] = ()


@dataclass(frozen=True, slots=True)
class DetectorFinding:
    """Normalized finding emitted by a deterministic detector before persistence."""

    fingerprint: str
    detector_key: DetectorKey
    detector_version: str
    severity: AlertSeverity
    confidence: Literal["high", "medium", "low"]
    target_ref: str
    project_id: str | None
    run_id: str | None
    task_id: str | None
    attempt_id: str | None
    title: str
    summary: str
    evidence_refs: tuple[str, ...]
    metrics: dict[str, object]
