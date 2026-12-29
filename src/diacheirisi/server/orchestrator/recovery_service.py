"""Startup recovery and reconciliation for stdio-child runtime restarts (FR-REC-02)."""

from __future__ import annotations

import contextlib
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import structlog

from diacheirisi.codex_adapter.protocol import CodingRuntimeAdapter, ThreadRef, ThreadSnapshot
from diacheirisi.core.detectors import UnexpectedChangeFact
from diacheirisi.core.state_machines import transition_attempt, transition_task, transition_turn
from diacheirisi.gitops.git_cli import GitCli, GitCommandError
from diacheirisi.gitops.snapshot import capture_worktree_snapshot
from diacheirisi.gitops.worktree import (
    WorktreeHandle,
    verify_worktree_integrity,
    verify_worktree_ownership,
)
from diacheirisi.schemas.enums import (
    AttemptState,
    BlockingReason,
    CommandState,
    RuntimeHostMode,
    Severity,
    TaskStatus,
    TurnStatus,
    WorkspaceState,
)
from diacheirisi.schemas.errors import DiacheirisiError, StorageError, WorkspaceQuarantinedError
from diacheirisi.schemas.events import EventScope
from diacheirisi.server.orchestrator.alert_service import AlertService
from diacheirisi.server.orchestrator.budget_service import BudgetService
from diacheirisi.server.orchestrator.lease_service import LeaseService
from diacheirisi.server.orchestrator.usage_service import UsageService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.journal import CommandJournal
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.settings import SettingsRepository
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository

_LOG = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class ReconciliationSummary:
    """Summary of startup reconciliation outcomes."""

    emergency_stop_active: bool
    unknown_commands_marked: int
    unknown_approvals_marked: int
    attempts_reconciled: int
    quarantined_workspaces: int


def _map_codex_turn_status(raw: str) -> TurnStatus:
    """Map Codex thread/read turn status string to normalized TurnStatus."""
    lowered = raw.lower()
    if lowered in {"inprogress", "in_progress", "start_requested"}:
        return TurnStatus.IN_PROGRESS
    if lowered == "completed":
        return TurnStatus.COMPLETED
    if lowered == "failed":
        return TurnStatus.FAILED
    if lowered == "interrupted":
        return TurnStatus.INTERRUPTED
    return TurnStatus.UNKNOWN


class RecoveryService:
    """Reconciles commands, approvals, worktrees, and active attempts on startup."""

    def __init__(
        self,
        *,
        db: Database,
        journal: CommandJournal,
        approvals_repo: ApprovalRepository,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        runtime_repo: RuntimeRepository,
        settings_repo: SettingsRepository,
        audit_repo: AuditRepository,
        broker: EventBroker,
        git: GitCli,
        worktrees_root: Path,
        adapter_getter: Callable[[], CodingRuntimeAdapter | None],
        halt_admission_cb: Callable[[str], None],
        connection_id_getter: Callable[[], str | None] | None = None,
        lease_service: LeaseService | None = None,
        budget_service: BudgetService | None = None,
        host_mode_getter: Callable[[], RuntimeHostMode] | None = None,
        runtime_identity_getter: Callable[[], str] | None = None,
        detached_reattached_getter: Callable[[], bool] | None = None,
        usage_service: UsageService | None = None,
        register_thread_task_cb: Callable[[str, str], None] | None = None,
        start_watchdog_cb: Callable[[str, int], None] | None = None,
        alert_service: AlertService | None = None,
        account_scope_getter: Callable[[], str] | None = None,
    ) -> None:
        """Initialize recovery service with storage, GitOps, and runtime references."""
        self._db = db
        self._journal = journal
        self._approvals_repo = approvals_repo
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._runtime_repo = runtime_repo
        self._settings_repo = settings_repo
        self._audit_repo = audit_repo
        self._broker = broker
        self._git = git
        self._worktrees_root = worktrees_root
        self._adapter_getter = adapter_getter
        self._halt_admission_cb = halt_admission_cb
        self._connection_id_getter = connection_id_getter
        self._lease_service = lease_service
        self._budget_service = budget_service
        self._host_mode_getter = host_mode_getter or (lambda: RuntimeHostMode.STDIO_CHILD)
        self._runtime_identity_getter = runtime_identity_getter or (lambda: "codex-stdio")
        self._detached_reattached_getter = detached_reattached_getter
        self._usage_service = usage_service
        self._register_thread_task_cb = register_thread_task_cb
        self._start_watchdog_cb = start_watchdog_cb
        self._alert_service = alert_service
        self._account_scope_getter = account_scope_getter

    async def reconcile_startup(self, *, current_generation: int) -> ReconciliationSummary:
        """Run stdio-child startup reconcile, failing closed on storage/domain errors (AC-44)."""
        try:
            return await self._reconcile_inner(current_generation=current_generation)
        except (DiacheirisiError, OSError) as exc:
            self._halt_admission_cb(f"Startup recovery failed closed: {exc}")
            if isinstance(exc, DiacheirisiError):
                raise
            raise StorageError(f"Startup recovery failed closed: {exc}") from exc

    async def _reconcile_inner(self, *, current_generation: int) -> ReconciliationSummary:
        """Execute command, approval, worktree, and attempt reconciliation."""
        host_mode = self._host_mode_getter()
        is_detached_surviving = host_mode is RuntimeHostMode.DETACHED_SOCKET and (
            self._detached_reattached_getter()
            if self._detached_reattached_getter is not None
            else True
        )
        estop = await self._settings_repo.get_emergency_stop()
        unresolved = await self._journal.list_unresolved()
        unknown_cmds = 0
        async with self._db.write_tx() as tx:
            for cmd in unresolved:
                if cmd.state in {CommandState.IN_FLIGHT, CommandState.ACKNOWLEDGED}:
                    # AC-30: in-flight RPC without confirmation becomes UNKNOWN and never re-sends.
                    await self._journal.transition_state(
                        tx,
                        cmd.operation_id,
                        CommandState.UNKNOWN,
                        result_ref="reconciled_unknown_on_restart",
                    )
                    unknown_cmds += 1
                elif cmd.state is CommandState.PENDING:
                    await self._journal.transition_state(
                        tx,
                        cmd.operation_id,
                        CommandState.FAILED,
                        result_ref="aborted_before_dispatch_on_restart",
                    )
            current_conn_ref = (
                self._connection_id_getter() if self._connection_id_getter is not None else None
            )
            approval_reason = (
                "Daemon restarted in detached-socket mode; awaiting thread/resume replay"
                if is_detached_surviving
                else f"Process restarted in {host_mode.value} mode; prior approval not replayed"
            )
            unknown_approvals = await self._approvals_repo.mark_pending_unknown_on_reconnect(
                tx,
                connection_generation=max(1, current_generation),
                current_connection_ref=current_conn_ref,
                mark_all=current_conn_ref is None,
                reason=approval_reason,
            )

        reconciled_count = 0
        quarantined_count = 0

        # Enforce deadline_at_ms on any expired active attempts before reconciling remaining work.
        expired_attempts = await self._tasks_repo.list_expired_active_attempts()
        for exp_att in expired_attempts:
            exp_task = await self._tasks_repo.get_task(exp_att.task_id)
            async with self._db.write_tx() as tx:
                next_att = transition_attempt(exp_att.state, AttemptState.FAILED)
                await self._tasks_repo.update_attempt_state(
                    tx, exp_att.id, state=next_att, failure_code="DEADLINE_EXPIRED"
                )
                await self._runtime_repo.release_thread_binding(tx, exp_att.id)
                if exp_task is not None:
                    if exp_task.status in {TaskStatus.RESERVED, TaskStatus.RUNNING}:
                        rec_state = transition_task(exp_task.status, TaskStatus.RECONCILING)
                        exp_task = await self._tasks_repo.update_task_status(
                            tx,
                            exp_task.id,
                            expected_version=exp_task.version,
                            status=rec_state,
                        )
                    if exp_task.status in {TaskStatus.RECONCILING, TaskStatus.VALIDATING}:
                        rt_state = transition_task(exp_task.status, TaskStatus.RETRY_WAIT)
                        await self._tasks_repo.update_task_status(
                            tx,
                            exp_task.id,
                            expected_version=exp_task.version,
                            status=rt_state,
                            last_error_code="DEADLINE_EXPIRED",
                        )
                    released_lease = False
                    if self._lease_service is not None:
                        released_lease = await self._lease_service.release_attempt_lease(
                            tx, task_id=exp_task.id, attempt_id=exp_att.id
                        )
                    else:
                        released_lease = True
                    if released_lease and self._budget_service is not None:
                        await self._budget_service.release_task_slot(
                            tx, project_id=exp_task.project_id, run_id=exp_task.run_id
                        )
            reconciled_count += 1

        # AC-59: move expired ACTIVE leases to RECONCILING without auto-redispatch.
        if self._lease_service is not None:
            reconciled_count += await self._lease_service.reconcile_expired_leases()

        active_attempt_ids: set[str] = set()
        tasks = await self._tasks_repo.list_tasks()
        for task in tasks:
            active_attempt = await self._tasks_repo.get_active_attempt_for_task(task.id)
            if active_attempt is None:
                continue
            active_attempt_ids.add(active_attempt.id)
            if (
                not is_detached_surviving
                and active_attempt.state is AttemptState.RECONCILING
                and active_attempt.failure_code == "LEASE_EXPIRED"
            ):
                continue
            was_quarantined = await self._reconcile_attempt(
                task,
                active_attempt,
                current_generation=current_generation,
                is_detached_surviving=is_detached_surviving,
            )
            reconciled_count += 1
            if was_quarantined:
                quarantined_count += 1

        quarantined_count += await self._verify_idle_worktrees(active_attempt_ids)

        env = await self._broker.emit(
            event_type="reconciliation.completed",
            source="orchestrator.recovery",
            payload={
                "hostMode": host_mode.value,
                "emergencyStopActive": estop.active,
                "unknownCommands": unknown_cmds,
                "unknownApprovals": unknown_approvals,
                "attemptsReconciled": reconciled_count,
                "quarantinedWorkspaces": quarantined_count,
            },
            severity=Severity.WARNING if quarantined_count > 0 else Severity.INFO,
        )
        _ = env
        return ReconciliationSummary(
            emergency_stop_active=estop.active,
            unknown_commands_marked=unknown_cmds,
            unknown_approvals_marked=unknown_approvals,
            attempts_reconciled=reconciled_count,
            quarantined_workspaces=quarantined_count,
        )

    async def _reconcile_attempt(
        self,
        task: TaskRecord,
        attempt: AttemptRecord,
        *,
        current_generation: int = 1,
        is_detached_surviving: bool = False,
    ) -> bool:
        """Reconcile a single active attempt's worktree, thread history, and state."""
        current_task = task
        current_attempt = attempt

        if current_attempt.state not in {AttemptState.RECONCILING, AttemptState.CREATED}:
            target_att = transition_attempt(current_attempt.state, AttemptState.RECONCILING)
            async with self._db.write_tx() as tx:
                current_attempt = await self._tasks_repo.update_attempt_state(
                    tx, current_attempt.id, state=target_att
                )
        if current_task.status in {
            TaskStatus.RESERVED,
            TaskStatus.RUNNING,
        }:
            target_tsk = transition_task(current_task.status, TaskStatus.RECONCILING)
            async with self._db.write_tx() as tx:
                current_task = await self._tasks_repo.update_task_status(
                    tx,
                    current_task.id,
                    expected_version=current_task.version,
                    status=target_tsk,
                )

        # 1. Verify Git worktree ownership and capture snapshot if workspace exists.
        worktree_ok = True
        if current_attempt.workspace_id is not None:
            worktree_ok = await self._verify_attempt_workspace(
                current_task, current_attempt.workspace_id
            )
            if not worktree_ok:
                await self._quarantine_attempt(
                    current_task,
                    current_attempt,
                    reason="Worktree failed ownership or Git verification on startup reconcile",
                )
                return True

        # 2. Query Codex thread/read(includeTurns=True) (+ thread/resume for detached-socket).
        binding = await self._runtime_repo.get_active_binding_for_attempt(current_attempt.id)
        turns = await self._runtime_repo.list_turns_for_attempt(current_attempt.id)
        snapshot: ThreadSnapshot | None = None
        adapter = self._adapter_getter()
        thread_rec = (
            await self._runtime_repo.get_thread(binding.thread_id) if binding is not None else None
        )
        if binding is not None and thread_rec is not None:
            current_scope = (
                self._account_scope_getter() if self._account_scope_getter is not None else None
            )
            if (
                current_scope is None or current_scope == "acct_unauthenticated"
            ) and adapter is not None:
                with contextlib.suppress(DiacheirisiError, ConnectionError):
                    acct = await adapter.account_info()
                    if acct.authenticated and acct.account_scope:
                        current_scope = acct.account_scope
            if (
                current_scope is not None
                and current_scope != "acct_unauthenticated"
                and thread_rec.account_scope != current_scope
            ):
                mismatch_reason = (
                    f"Account scope mismatch on startup reconcile: expected "
                    f"'{thread_rec.account_scope}', got '{current_scope}'"
                )
                self._halt_admission_cb(mismatch_reason)
                async with self._db.write_tx() as tx:
                    await self._audit_repo.append(
                        tx,
                        actor="system:recovery",
                        action="runtime.account.mismatch",
                        target=current_attempt.id,
                        reason=mismatch_reason,
                    )
                    env = await self._broker.emit_in_tx(
                        tx,
                        event_type="runtime.account.mismatch",
                        source="orchestrator.recovery",
                        scope=EventScope(
                            project_id=current_task.project_id,
                            run_id=current_task.run_id,
                            task_id=current_task.id,
                            attempt_id=current_attempt.id,
                            thread_id=thread_rec.id,
                            connection_generation=max(1, current_generation),
                        ),
                        payload={
                            "expectedAccountScope": thread_rec.account_scope,
                            "actualAccountScope": current_scope,
                            "source": "recovery",
                        },
                        severity=Severity.CRITICAL,
                    )
                if env is not None:
                    self._broker.publish_envelope(env)
                return False
        if binding is not None and thread_rec is not None and adapter is not None:
            ref = ThreadRef(
                runtime_identity=self._runtime_identity_getter(),
                account_scope=thread_rec.account_scope,
                thread_id=thread_rec.codex_thread_id,
                connection_generation=(
                    max(1, current_generation)
                    if is_detached_surviving
                    else max(1, binding.generation)
                ),
            )
            try:
                if is_detached_surviving and self._usage_service is not None:
                    expected_hist = next(
                        (t.codex_turn_id for t in reversed(turns) if t.codex_turn_id),
                        None,
                    )
                    # P4_SPEC §5.1.5: seed attach-baseline expectation BEFORE thread/resume.
                    self._usage_service.mark_thread_attaching(
                        thread_rec.id,
                        expected_historical_codex_turn_id=expected_hist,
                    )
                read_snap = await adapter.read_thread(ref, include_turns=True)
                if is_detached_surviving:
                    resume_snap = await adapter.resume_thread(ref)
                    snapshot = resume_snap if resume_snap.turns else read_snap
                else:
                    snapshot = read_snap
            except (DiacheirisiError, ConnectionError) as exc:
                _LOG.warning(
                    "recovery.thread_read_failed",
                    attempt_id=current_attempt.id,
                    error=str(exc),
                )

        now = datetime.now(UTC)
        snapshot_turns = (
            {t.turn_id: t.status for t in snapshot.turns} if snapshot is not None else {}
        )
        still_in_progress = is_detached_surviving and any(
            _map_codex_turn_status(st) is TurnStatus.IN_PROGRESS for st in snapshot_turns.values()
        )
        if still_in_progress and thread_rec is not None:
            async with self._db.write_tx() as tx:
                for turn in turns:
                    if turn.normalized_status in {
                        TurnStatus.COMPLETED,
                        TurnStatus.FAILED,
                        TurnStatus.INTERRUPTED,
                    }:
                        continue
                    mapped = (
                        _map_codex_turn_status(snapshot_turns[turn.codex_turn_id])
                        if turn.codex_turn_id and turn.codex_turn_id in snapshot_turns
                        else TurnStatus.IN_PROGRESS
                    )
                    if turn.normalized_status is not mapped:
                        next_turn_status = transition_turn(turn.normalized_status, mapped)
                        await self._runtime_repo.update_turn_status(
                            tx,
                            turn.id,
                            raw_status=f"reconnected:{mapped.value.lower()}",
                            normalized_status=next_turn_status,
                        )
                fresh_gen = current_attempt.lease_generation
                if self._lease_service is not None:
                    fresh_lease = (
                        await self._lease_service.reacquire_attempt_lease_preserving_reservations(
                            tx,
                            task_id=current_task.id,
                            attempt_id=current_attempt.id,
                            now=now,
                        )
                    )
                    fresh_gen = fresh_lease.generation
                if current_attempt.state is AttemptState.RECONCILING:
                    current_attempt = await self._tasks_repo.reactivate_reconciling_attempt(
                        tx,
                        current_attempt.id,
                        lease_generation=fresh_gen,
                        now=now,
                    )
                if current_task.status is TaskStatus.RECONCILING:
                    running_task = transition_task(current_task.status, TaskStatus.RUNNING)
                    await self._tasks_repo.update_task_status(
                        tx,
                        current_task.id,
                        expected_version=current_task.version,
                        status=running_task,
                        blocking_reasons=(),
                        clear_last_error=True,
                        now=now,
                    )
                await self._runtime_repo.update_thread_binding_generation(
                    tx,
                    current_attempt.id,
                    generation=max(1, current_generation),
                )
                await self._audit_repo.append(
                    tx,
                    actor="system:recovery",
                    action="attempt.reconnected",
                    target=current_attempt.id,
                    reason=(
                        "Re-attached surviving detached-socket turn as ACTIVE "
                        f"(gen {current_generation})"
                    ),
                )
            if self._register_thread_task_cb is not None:
                self._register_thread_task_cb(thread_rec.id, current_task.id)
            if self._start_watchdog_cb is not None:
                remaining_s = (
                    max(1, int((current_attempt.deadline_at - now).total_seconds()))
                    if current_attempt.deadline_at is not None
                    else current_task.contract.budget.max_wall_time_seconds
                )
                self._start_watchdog_cb(current_attempt.id, remaining_s)
            return False

        completed_on_runtime = False
        async with self._db.write_tx() as tx:
            if binding is not None:
                await self._runtime_repo.release_thread_binding(
                    tx, current_attempt.id, released_at=now
                )

            for turn in turns:
                if turn.normalized_status in {
                    TurnStatus.COMPLETED,
                    TurnStatus.FAILED,
                    TurnStatus.INTERRUPTED,
                }:
                    continue
                mapped = (
                    _map_codex_turn_status(snapshot_turns[turn.codex_turn_id])
                    if turn.codex_turn_id and turn.codex_turn_id in snapshot_turns
                    else TurnStatus.UNKNOWN
                )
                if mapped is TurnStatus.COMPLETED:
                    completed_on_runtime = True
                if turn.normalized_status is not mapped:
                    next_turn_status = transition_turn(turn.normalized_status, mapped)
                    await self._runtime_repo.update_turn_status(
                        tx,
                        turn.id,
                        raw_status=f"reconciled:{mapped.value.lower()}",
                        normalized_status=next_turn_status,
                        ended_at=now if mapped is not TurnStatus.UNKNOWN else None,
                    )

            if completed_on_runtime and current_attempt.state is AttemptState.RECONCILING:
                ended_att = transition_attempt(current_attempt.state, AttemptState.EXECUTION_ENDED)
                await self._tasks_repo.update_attempt_state(tx, current_attempt.id, state=ended_att)
                if current_task.status is TaskStatus.RECONCILING:
                    val_task = transition_task(current_task.status, TaskStatus.VALIDATING)
                    await self._tasks_repo.update_task_status(
                        tx,
                        current_task.id,
                        expected_version=current_task.version,
                        status=val_task,
                    )
            else:
                if current_attempt.state is AttemptState.RECONCILING:
                    failed_att = transition_attempt(current_attempt.state, AttemptState.FAILED)
                    await self._tasks_repo.update_attempt_state(
                        tx,
                        current_attempt.id,
                        state=failed_att,
                        failure_code="RUNTIME_RESTARTED",
                    )
                elif current_attempt.state is AttemptState.CREATED:
                    failed_att = transition_attempt(current_attempt.state, AttemptState.FAILED)
                    await self._tasks_repo.update_attempt_state(
                        tx,
                        current_attempt.id,
                        state=failed_att,
                        failure_code="ABORTED_BEFORE_DISPATCH",
                    )
                if current_task.status is TaskStatus.RECONCILING:
                    retry_task = transition_task(current_task.status, TaskStatus.RETRY_WAIT)
                    await self._tasks_repo.update_task_status(
                        tx,
                        current_task.id,
                        expected_version=current_task.version,
                        status=retry_task,
                    )

            await self._audit_repo.append(
                tx,
                actor="system:recovery",
                action="attempt.reconciled",
                target=current_attempt.id,
                reason=(
                    "Reconciled completed turn to VALIDATING"
                    if completed_on_runtime
                    else (
                        f"Interrupted {self._host_mode_getter().value} "
                        "process reconciled to RETRY_WAIT"
                    )
                ),
            )
            released_lease = False
            if self._lease_service is not None:
                released_lease = await self._lease_service.release_attempt_lease(
                    tx, task_id=current_task.id, attempt_id=current_attempt.id, now=now
                )
            elif current_attempt.state in {AttemptState.RECONCILING, AttemptState.CREATED}:
                released_lease = True
            if released_lease and self._budget_service is not None:
                await self._budget_service.release_task_slot(
                    tx, project_id=current_task.project_id, run_id=current_task.run_id, now=now
                )
        return False

    async def _verify_idle_worktrees(self, active_attempt_ids: set[str]) -> int:
        """Verify idle non-active managed worktrees on startup and quarantine tampering (AC-31)."""
        quarantined = 0
        workspaces = await self._tasks_repo.list_workspaces()
        for ws in workspaces:
            if ws.kind == "integration":
                continue
            if ws.state not in {
                WorkspaceState.READY,
                WorkspaceState.CANDIDATE,
                WorkspaceState.INTEGRATED,
            }:
                continue
            if ws.owner_attempt_id is not None and ws.owner_attempt_id in active_attempt_ids:
                continue
            project = await self._projects_repo.get_project(ws.project_id)
            if project is None:
                continue
            expected_head = ws.expected_head_sha or ws.candidate_sha or ws.base_sha
            handle = WorktreeHandle(
                workspace_id=ws.id,
                repo_identity=project.repo_identity,
                worktree_path=ws.canonical_path,
                branch_ref=ws.branch_ref,
                base_sha=ws.base_sha,
                owner_attempt_id=ws.owner_attempt_id or ws.owner_run_id or ws.id,
            )
            try:
                await verify_worktree_integrity(
                    self._git,
                    repo_path=Path(project.canonical_root),
                    worktrees_root=self._worktrees_root,
                    handle=handle,
                    expected_head_sha=expected_head,
                    allow_dirty=False,
                )
            except (WorkspaceQuarantinedError, GitCommandError, DiacheirisiError) as exc:
                quarantined += 1
                await self._quarantine_idle_workspace(ws.id, project.id, exc_reason=str(exc))
        return quarantined

    async def _quarantine_idle_workspace(
        self,
        workspace_id: str,
        project_id: str,
        *,
        exc_reason: str,
    ) -> None:
        """Persist QUARANTINED state for an externally tampered idle workspace (AC-31)."""
        ws = await self._tasks_repo.get_workspace(workspace_id)
        if ws is None:
            return
        async with self._db.write_tx() as tx:
            await self._tasks_repo.update_workspace_state(
                tx, ws.id, state=WorkspaceState.QUARANTINED, external_modified=True
            )
            task_id: str | None = None
            run_id = ws.owner_run_id
            resolved_attempt_id: str | None = None
            if ws.owner_attempt_id is not None:
                att = await self._tasks_repo.get_attempt(ws.owner_attempt_id)
                if att is not None:
                    resolved_attempt_id = att.id
                    task_id = att.task_id
                    task = await self._tasks_repo.get_task(att.task_id)
                    if task is not None:
                        run_id = task.run_id
                        if task.status not in {
                            TaskStatus.COMPLETED,
                            TaskStatus.SKIPPED,
                            TaskStatus.CANCELLED,
                            TaskStatus.FAILED,
                        }:
                            reasons = tuple(
                                sorted(
                                    {*task.blocking_reasons, BlockingReason.SCOPE_CONFLICT},
                                    key=lambda r: r.value,
                                )
                            )
                            await self._tasks_repo.update_task_status(
                                tx,
                                task.id,
                                expected_version=task.version,
                                status=task.status,
                                blocking_reasons=reasons,
                            )
            await self._audit_repo.append(
                tx,
                actor="system:recovery",
                action="workspace.quarantined",
                target=ws.id,
                reason=exc_reason,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="workspace.quarantined",
                source="orchestrator.recovery",
                scope=EventScope(
                    project_id=project_id,
                    run_id=run_id,
                    task_id=task_id,
                    attempt_id=ws.owner_attempt_id,
                ),
                payload={"reason": exc_reason, "workspaceId": ws.id},
                severity=Severity.ERROR,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        if self._alert_service is not None:
            resolved_run_id: str | None = None
            if run_id is not None:
                run_rec = await self._projects_repo.get_run(run_id)
                if run_rec is not None:
                    resolved_run_id = run_rec.id
            self._alert_service.record_unexpected_change(
                UnexpectedChangeFact(
                    target_ref=ws.id,
                    reason=exc_reason,
                    project_id=project_id,
                    run_id=resolved_run_id,
                    task_id=task_id,
                    attempt_id=resolved_attempt_id,
                    evidence_refs=(ws.id,),
                )
            )
            await self._alert_service.evaluate_now()

    async def _verify_attempt_workspace(self, task: TaskRecord, workspace_id: str) -> bool:
        """Verify Git worktree ownership and capture current diff status."""
        ws = await self._tasks_repo.get_workspace(workspace_id)
        project = await self._projects_repo.get_project(task.project_id)
        if ws is None or project is None or ws.owner_attempt_id is None:
            return False
        handle = WorktreeHandle(
            workspace_id=ws.id,
            repo_identity=project.repo_identity,
            worktree_path=ws.canonical_path,
            branch_ref=ws.branch_ref,
            base_sha=ws.base_sha,
            owner_attempt_id=ws.owner_attempt_id,
        )
        try:
            await verify_worktree_ownership(
                self._git,
                repo_path=Path(project.canonical_root),
                worktrees_root=self._worktrees_root,
                handle=handle,
            )
            await capture_worktree_snapshot(
                self._git, Path(ws.canonical_path), baseline_sha=ws.base_sha
            )
        except WorkspaceQuarantinedError, GitCommandError, DiacheirisiError:
            return False
        return True

    async def _quarantine_attempt(
        self,
        task: TaskRecord,
        attempt: AttemptRecord,
        *,
        reason: str,
    ) -> None:
        """Quarantine a workspace and attempt on ownership/Git verification failure."""
        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            if attempt.workspace_id is not None:
                await self._tasks_repo.update_workspace_state(
                    tx,
                    attempt.workspace_id,
                    state=WorkspaceState.QUARANTINED,
                    external_modified=True,
                )
            q_state = transition_attempt(attempt.state, AttemptState.QUARANTINED)
            await self._tasks_repo.update_attempt_state(
                tx, attempt.id, state=q_state, failure_code="WORKSPACE_QUARANTINED", now=now
            )
            await self._runtime_repo.release_thread_binding(tx, attempt.id, released_at=now)
            released_lease = False
            if self._lease_service is not None:
                released_lease = await self._lease_service.release_attempt_lease(
                    tx, task_id=task.id, attempt_id=attempt.id, now=now
                )
            elif attempt.state in {
                AttemptState.CREATED,
                AttemptState.DISPATCHING,
                AttemptState.ACTIVE,
                AttemptState.STOP_REQUESTED,
                AttemptState.RECONCILING,
            }:
                released_lease = True
            if released_lease and self._budget_service is not None:
                await self._budget_service.release_task_slot(
                    tx, project_id=task.project_id, run_id=task.run_id, now=now
                )
            if task.status is TaskStatus.RECONCILING:
                next_task = transition_task(task.status, TaskStatus.RETRY_WAIT)
                await self._tasks_repo.update_task_status(
                    tx, task.id, expected_version=task.version, status=next_task, now=now
                )
            await self._audit_repo.append(
                tx,
                actor="system:recovery",
                action="workspace.quarantined",
                target=attempt.id,
                reason=reason,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="workspace.quarantined",
                source="orchestrator.recovery",
                scope=EventScope(
                    project_id=task.project_id,
                    run_id=task.run_id,
                    task_id=task.id,
                    attempt_id=attempt.id,
                ),
                payload={"reason": reason, "workspaceId": attempt.workspace_id},
                severity=Severity.ERROR,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        if self._alert_service is not None:
            self._alert_service.record_unexpected_change(
                UnexpectedChangeFact(
                    target_ref=attempt.workspace_id or attempt.id,
                    reason=reason,
                    project_id=task.project_id,
                    run_id=task.run_id,
                    task_id=task.id,
                    attempt_id=attempt.id,
                    evidence_refs=(attempt.workspace_id or attempt.id,),
                )
            )
            await self._alert_service.evaluate_now()
