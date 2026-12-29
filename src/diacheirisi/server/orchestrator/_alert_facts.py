"""Fact snapshot gathering for deterministic detector evaluation in AlertService."""

from __future__ import annotations

import shutil
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

from diacheirisi.core.detectors import (
    ActiveTurnProgressFact,
    BudgetStatusFact,
    CommandFailureFact,
    DetectorFacts,
    FileOverlapFact,
    GateFailureFact,
    PendingApprovalFact,
    ScopeViolationFact,
    UnexpectedChangeFact,
)
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.enums import (
    ApprovalState,
    BudgetDimension,
    BudgetScopeType,
    GateResult,
    GateType,
    WorkspaceState,
)
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.budgets import BudgetRepository
from diacheirisi.store.repos.gates import GateRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.tasks import TaskRepository


@dataclass
class ActiveTurnTracker:
    """Mutable progress and active-command state for one running attempt turn."""

    attempt_id: str
    task_id: str
    run_id: str
    project_id: str
    turn_id: str
    last_progress_at_ms: int
    active_command_item_id: str | None = None
    active_command_started_at_ms: int | None = None
    active_command_label: str | None = None
    evidence_refs: tuple[str, ...] = ()


async def collect_detector_facts(
    *,
    now_ms: int,
    data_dir: Path,
    config: DiacheirisiConfig,
    runtime_healthy: bool,
    runtime_disconnected_reason: str | None,
    tasks_repo: TaskRepository,
    runtime_repo: RuntimeRepository,
    approvals_repo: ApprovalRepository,
    gates_repo: GateRepository,
    budgets_repo: BudgetRepository,
    active_turns: Sequence[ActiveTurnTracker],
    command_failures: Sequence[CommandFailureFact],
    scope_violations: Sequence[ScopeViolationFact],
    file_overlaps: Sequence[FileOverlapFact],
    unexpected_changes: Sequence[UnexpectedChangeFact],
    disk_usage_getter: Callable[[Path], int] | None = None,
) -> DetectorFacts:
    """Build an immutable DetectorFacts snapshot from active state and store repos."""
    active_attempts = await tasks_repo.list_active_attempts()
    pending_approvals = await approvals_repo.list_approvals(state=ApprovalState.PENDING)
    pending_turn_ids: set[str] = set()
    pending_input_turn_ids: set[str] = set()
    approval_facts: list[PendingApprovalFact] = []

    for apr in pending_approvals:
        pending_turn_ids.add(apr.turn_id)
        if apr.method == "item/tool/requestUserInput":
            pending_input_turn_ids.add(apr.turn_id)
        turn_rec = await runtime_repo.get_turn(apr.turn_id)
        attempt_id = turn_rec.attempt_id if turn_rec is not None else None
        task_id: str | None = None
        run_id: str | None = None
        project_id: str | None = None
        if attempt_id is not None:
            att = await tasks_repo.get_attempt(attempt_id)
            if att is not None:
                task_id = att.task_id
                task = await tasks_repo.get_task(att.task_id)
                if task is not None:
                    run_id = task.run_id
                    project_id = task.project_id
        approval_facts.append(
            PendingApprovalFact(
                approval_id=apr.id,
                target_ref=attempt_id or apr.turn_id,
                created_at_ms=int(apr.created_at.timestamp() * 1000),
                project_id=project_id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                evidence_refs=(apr.id,),
            )
        )

    turn_facts: list[ActiveTurnProgressFact] = []
    for tracker in active_turns:
        turn_facts.append(
            ActiveTurnProgressFact(
                attempt_id=tracker.attempt_id,
                task_id=tracker.task_id,
                run_id=tracker.run_id,
                project_id=tracker.project_id,
                turn_id=tracker.turn_id,
                last_progress_at_ms=tracker.last_progress_at_ms,
                is_waiting_approval=tracker.turn_id in pending_turn_ids,
                is_waiting_input=tracker.turn_id in pending_input_turn_ids,
                active_command_started_at_ms=tracker.active_command_started_at_ms,
                active_command_label=tracker.active_command_label,
                evidence_refs=tracker.evidence_refs,
            )
        )

    gate_runs = await gates_repo.list_gate_runs(include_stale=True)
    gate_failures: list[GateFailureFact] = []
    derived_scope_violations = list(scope_violations)
    seen_scope_fps: set[tuple[str, str]] = {
        (v.target_ref, v.path) for v in derived_scope_violations
    }
    for grun in gate_runs:
        if (
            not grun.stale
            and grun.gate_type == GateType.SCOPE.value
            and grun.result == GateResult.FAIL.value
        ):
            target_ref = grun.attempt_id or grun.task_id or grun.run_id
            for finding in grun.findings:
                path_val = str(finding.get("path", finding.get("file", "")))
                reason_val = str(finding.get("reason", ""))
                if path_val and (target_ref, path_val) not in seen_scope_fps:
                    seen_scope_fps.add((target_ref, path_val))
                    derived_scope_violations.append(
                        ScopeViolationFact(
                            target_ref=target_ref,
                            path=path_val,
                            is_denied_path="denied" in reason_val.lower(),
                            project_id=grun.project_id,
                            run_id=grun.run_id,
                            task_id=grun.task_id,
                            attempt_id=grun.attempt_id,
                            evidence_refs=(grun.id,),
                        )
                    )
        if grun.result not in {GateResult.FAIL.value, GateResult.ERROR.value}:
            continue
        if grun.candidate_sha is None:
            continue
        gate_failures.append(
            GateFailureFact(
                target_ref=grun.task_id or grun.run_id,
                gate_id=grun.gate_id,
                candidate_sha=grun.candidate_sha,
                project_id=grun.project_id,
                run_id=grun.run_id,
                task_id=grun.task_id,
                attempt_id=grun.attempt_id,
                evidence_refs=(grun.id,),
            )
        )

    derived_unexpected = list(unexpected_changes)
    seen_ws_targets: set[str] = {u.target_ref for u in derived_unexpected}
    for ws in await tasks_repo.list_workspaces():
        if (ws.state is WorkspaceState.QUARANTINED or ws.external_modified) and (
            ws.id not in seen_ws_targets
        ):
            seen_ws_targets.add(ws.id)
            derived_unexpected.append(
                UnexpectedChangeFact(
                    target_ref=ws.id,
                    reason="workspace_quarantined_or_externally_modified",
                    project_id=ws.project_id,
                    run_id=ws.owner_run_id,
                    attempt_id=ws.owner_attempt_id,
                    evidence_refs=(ws.id,),
                )
            )

    token_ledgers = await budgets_repo.list_ledgers(dimension=BudgetDimension.TOKENS.value)
    budget_facts: list[BudgetStatusFact] = []
    for ledger in token_ledgers:
        if ledger.limit_value is None:
            continue
        project_id = ledger.scope_id if ledger.scope_type == BudgetScopeType.PROJECT.value else None
        run_id = ledger.scope_id if ledger.scope_type == BudgetScopeType.RUN.value else None
        task_id = ledger.scope_id if ledger.scope_type == BudgetScopeType.TASK.value else None
        budget_facts.append(
            BudgetStatusFact(
                target_ref=f"{ledger.scope_type}:{ledger.scope_id}",
                consumed_tokens=ledger.consumed,
                unknown_tokens=ledger.unknown_amount,
                soft_limit=ledger.limit_value,
                warn_percent=config.budget.warn_percent,
                project_id=project_id,
                run_id=run_id,
                task_id=task_id,
                evidence_refs=(ledger.id,),
            )
        )

    free_disk: int | None = None
    if disk_usage_getter is not None:
        free_disk = disk_usage_getter(data_dir)
    else:
        try:
            target = data_dir if data_dir.exists() else data_dir.parent
            free_disk = shutil.disk_usage(target).free
        except OSError:
            free_disk = None

    return DetectorFacts(
        now_ms=now_ms,
        runtime_healthy=runtime_healthy,
        runtime_disconnected_reason=runtime_disconnected_reason,
        has_active_attempts=bool(active_attempts),
        free_disk_bytes=free_disk,
        max_pending_approvals_per_run=5,
        command_failures=tuple(command_failures),
        active_turns=tuple(turn_facts),
        scope_violations=tuple(derived_scope_violations),
        file_overlaps=tuple(file_overlaps),
        gate_failures=tuple(gate_failures),
        budgets=tuple(budget_facts),
        pending_approvals=tuple(approval_facts),
        unexpected_changes=tuple(derived_unexpected),
    )
