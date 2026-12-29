"""Event-driven DAG dependency evaluator and concurrency/lease-fenced scheduler (§5.2)."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import structlog

from diacheirisi.core.path_scope import normalize_scope_pattern
from diacheirisi.core.policy import EffectivePolicy
from diacheirisi.core.scheduler import (
    ActiveAttemptInfo,
    ActivePathReservation,
    SchedulerCandidateTask,
    SchedulerSnapshot,
    select_next_candidates,
)
from diacheirisi.core.state_machines import transition_task
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.domain import CommandIntent, Project, RuntimeCapabilities, TaskInputRef
from diacheirisi.schemas.enums import (
    BlockingReason,
    CapabilityState,
    CommandState,
    DependencyCondition,
    IntegrationSnapshotState,
    PathAccessMode,
    RunStatus,
    TaskStatus,
    TaskType,
    TrustStatus,
    WorkspaceMode,
)
from diacheirisi.schemas.errors import BudgetExceededError, DiacheirisiError, StateConflictError
from diacheirisi.schemas.handoff import HandoffBundlePayload
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.orchestrator._dispatch_ops import DispatchCoordinator
from diacheirisi.server.orchestrator.budget_service import BudgetService, to_core_ledger
from diacheirisi.server.orchestrator.lease_service import LeaseService
from diacheirisi.server.orchestrator.runtime_service import compute_effective_policy_for_run_task
from diacheirisi.server.orchestrator.snapshot_service import (
    SnapshotService,
    collect_code_upstream_tasks,
    compute_upstream_inputs_for_tasks,
)
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.journal import CommandJournal
from diacheirisi.store.repos.handoffs import HandoffRepository
from diacheirisi.store.repos.leases import LeaseRepository
from diacheirisi.store.repos.projects import ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.settings import SettingsRepository
from diacheirisi.store.repos.snapshots import SnapshotRepository
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository
from diacheirisi.store.repos.workflows import TaskDependencyRecord, WorkflowRepository

_LOG = structlog.get_logger(__name__)


class SchedulerService:
    """Event-driven scheduler unlocking DAG dependencies and dispatching fenced attempts."""

    def __init__(
        self,
        *,
        db: Database,
        journal: CommandJournal,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        workflows_repo: WorkflowRepository,
        leases_repo: LeaseRepository,
        settings_repo: SettingsRepository,
        audit_repo: AuditRepository,
        broker: EventBroker,
        lease_service: LeaseService,
        budget_service: BudgetService,
        dispatcher: DispatchCoordinator,
        config_getter: Callable[[], DiacheirisiConfig],
        runtime_ready_getter: Callable[[], bool],
        account_ready_getter: Callable[[], bool],
        connection_generation_getter: Callable[[], int],
        admission_halted_getter: Callable[[], str | None],
        setup_reason_getter: Callable[[], str | None],
        policy_for_run_task_getter: Callable[
            [Project, WorkflowRunRecord, TaskRecord], EffectivePolicy
        ]
        | None = None,
        snapshots_repo: SnapshotRepository | None = None,
        handoffs_repo: HandoffRepository | None = None,
        snapshot_service: SnapshotService | None = None,
        quota_exhausted_getter: Callable[[], bool] | None = None,
        alert_auto_pause_getter: Callable[[str | None], bool] | None = None,
        active_native_children_getter: Callable[[], tuple[ActiveAttemptInfo, ...]] | None = None,
        active_supervisor_attempts_getter: Callable[[], tuple[ActiveAttemptInfo, ...]]
        | None = None,
        isolated_no_native_adapter_available_getter: Callable[[], bool] | None = None,
        capabilities_getter: Callable[[], RuntimeCapabilities | None] | None = None,
    ) -> None:
        """Initialize event-driven scheduler service with store, lease, and dispatch hooks."""
        self._db = db
        self._journal = journal
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._workflows_repo = workflows_repo
        self._leases_repo = leases_repo
        self._settings_repo = settings_repo
        self._audit_repo = audit_repo
        self._broker = broker
        self._lease_service = lease_service
        self._budget_service = budget_service
        self._dispatcher = dispatcher
        self._config_getter = config_getter
        self._runtime_ready_getter = runtime_ready_getter
        self._account_ready_getter = account_ready_getter
        self._connection_generation_getter = connection_generation_getter
        self._admission_halted_getter = admission_halted_getter
        self._setup_reason_getter = setup_reason_getter
        self._policy_for_run_task_getter = policy_for_run_task_getter
        self._snapshots_repo = snapshots_repo
        self._handoffs_repo = handoffs_repo
        self._snapshot_service = snapshot_service
        self._quota_exhausted_getter = quota_exhausted_getter
        self._alert_auto_pause_getter = alert_auto_pause_getter
        self._active_native_children_getter = active_native_children_getter
        self._active_supervisor_attempts_getter = active_supervisor_attempts_getter
        self._isolated_no_native_adapter_available_getter = (
            isolated_no_native_adapter_available_getter
        )
        self._capabilities_getter = capabilities_getter

        self._wakeup = asyncio.Event()
        self._schedule_lock = asyncio.Lock()
        self._loop_task: asyncio.Task[None] | None = None
        self._dispatch_tasks: set[asyncio.Task[None]] = set()

    def bind_p3_services(
        self,
        *,
        snapshots_repo: SnapshotRepository,
        handoffs_repo: HandoffRepository,
        snapshot_service: SnapshotService,
    ) -> None:
        """Bind Phase 3 snapshot and handoff services after context wiring."""
        self._snapshots_repo = snapshots_repo
        self._handoffs_repo = handoffs_repo
        self._snapshot_service = snapshot_service

    def bind_p4_services(
        self,
        *,
        alert_auto_pause_getter: Callable[[str | None], bool] | None = None,
        active_supervisor_attempts_getter: Callable[[], tuple[ActiveAttemptInfo, ...]]
        | None = None,
    ) -> None:
        """Bind Phase 4 alert auto-pause and supervisor attempt accounting hooks."""
        if alert_auto_pause_getter is not None:
            self._alert_auto_pause_getter = alert_auto_pause_getter
        if active_supervisor_attempts_getter is not None:
            self._active_supervisor_attempts_getter = active_supervisor_attempts_getter

    def request_schedule(self) -> None:
        """Wake the event-driven scheduler loop without polling."""
        self._wakeup.set()

    def start(self) -> None:
        """Start the background event-driven scheduler loop."""
        if self._loop_task is not None and not self._loop_task.done():
            return
        self._loop_task = asyncio.create_task(self._schedule_loop())

    async def stop(self) -> None:
        """Stop the scheduler loop and cancel in-flight dispatch supervisor tasks."""
        if self._loop_task is not None and not self._loop_task.done():
            self._loop_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._loop_task
        self._loop_task = None
        for task in list(self._dispatch_tasks):
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        self._dispatch_tasks.clear()

    async def _schedule_loop(self) -> None:
        """Wait for wakeup events and execute scheduler ticks cleanly."""
        while True:
            await self._wakeup.wait()
            self._wakeup.clear()
            try:
                await self.tick_schedule()
            except DiacheirisiError as exc:
                _LOG.warning("scheduler.tick_failed", code=exc.code, error=exc.message)

    async def _find_matching_artifact(
        self,
        pred_task_id: str,
        required_type: str | None,
    ) -> tuple[str, str] | None:
        """Find latest artifact (id, sha256) produced by pred_task_id matching required_type."""
        rows = await self._db.fetch_all(
            """
            SELECT id, sha256, type
              FROM artifacts
             WHERE producer_ref = ?
             ORDER BY created_at_ms DESC
            """,
            (pred_task_id,),
        )
        for row in rows:
            art_type = str(row["type"])
            if required_type is None or art_type == required_type:
                return str(row["id"]), str(row["sha256"])
        return None

    async def _check_dependency_satisfaction(
        self,
        dep: TaskDependencyRecord,
        tasks_by_id: dict[str, TaskRecord],
    ) -> tuple[bool, tuple[str, str] | None]:
        """Evaluate whether a single dependency edge is satisfied and return bound artifact."""
        pred = tasks_by_id.get(dep.predecessor_id)
        if dep.condition is DependencyCondition.MANUAL:
            return dep.manual_satisfied, None

        if pred is None:
            return False, None

        if dep.condition is DependencyCondition.ACCEPTED:
            if pred.status is TaskStatus.COMPLETED:
                return True, None
            if dep.optional and pred.status is TaskStatus.SKIPPED:
                return True, None
            return False, None

        if dep.condition is DependencyCondition.ARTIFACT:
            if pred.status is TaskStatus.COMPLETED:
                matched = await self._find_matching_artifact(pred.id, dep.required_artifact_type)
                if matched is not None:
                    return True, matched
                return False, None
            if dep.optional and pred.status is TaskStatus.SKIPPED:
                return True, None
            return False, None

        return False, None

    async def _set_pending_blocking_reasons(
        self,
        task: TaskRecord,
        reasons: tuple[BlockingReason, ...],
        *,
        now: datetime,
    ) -> None:
        """Update PENDING task blocking reasons only when changed to avoid churn."""
        if task.blocking_reasons == reasons:
            return
        async with self._db.write_tx() as tx:
            await self._tasks_repo.update_task_status(
                tx,
                task.id,
                expected_version=task.version,
                status=TaskStatus.PENDING,
                blocking_reasons=reasons,
                now=now,
            )

    async def evaluate_dependencies_and_ready(self, run_id: str | None = None) -> int:
        """Unlock PENDING tasks (and re-validate READY tasks) against deps and code snapshots."""
        runs: list[WorkflowRunRecord]
        if run_id is not None:
            one = await self._projects_repo.get_run(run_id)
            runs = [one] if one is not None else []
        else:
            runs = await self._projects_repo.list_runs(status=RunStatus.RUNNING)

        unlocked = 0
        now = datetime.now(UTC)
        for run in runs:
            if run.definition_id is None or run.status is not RunStatus.RUNNING:
                continue
            tasks = await self._tasks_repo.list_tasks(run_id=run.id)
            tasks_by_id = {t.id: t for t in tasks}
            all_deps = await self._workflows_repo.list_task_dependencies(run.id)
            deps_by_task: dict[str, list[TaskDependencyRecord]] = {}
            for dep in all_deps:
                deps_by_task.setdefault(dep.task_id, []).append(dep)

            # Re-validate READY tasks that rely on code snapshots or bound artifacts.
            for task in tasks:
                if task.status is not TaskStatus.READY:
                    continue
                task_deps = deps_by_task.get(task.id, [])
                has_code, upstream_tasks, all_code_ok = collect_code_upstream_tasks(
                    task, tasks_by_id, all_deps
                )
                has_artifact = any(d.condition is DependencyCondition.ARTIFACT for d in task_deps)
                if not has_code and not has_artifact:
                    continue

                non_code_ok = True
                for dep in task_deps:
                    if dep.condition is DependencyCondition.CODE:
                        continue
                    ok, matched = await self._check_dependency_satisfaction(dep, tasks_by_id)
                    if not ok:
                        non_code_ok = False
                        break
                    if dep.condition is DependencyCondition.ARTIFACT and matched is not None:
                        art_id, art_sha = matched
                        if not any(
                            inp.artifact_id == art_id and inp.sha256 == art_sha
                            for inp in task.contract.inputs
                        ):
                            non_code_ok = False
                            break

                demote_reasons: tuple[BlockingReason, ...] | None = None
                if not non_code_ok or (has_code and not all_code_ok):
                    demote_reasons = (BlockingReason.DEPENDENCY,)
                elif has_code and self._snapshots_repo is not None:
                    up_hash, _inputs, _map = await compute_upstream_inputs_for_tasks(
                        run_base_sha=run.base_sha,
                        upstream_tasks=upstream_tasks,
                        tasks_repo=self._tasks_repo,
                    )
                    snap = await self._snapshots_repo.find_reusable_snapshot(run.id, up_hash)
                    if snap is None:
                        demote_reasons = (BlockingReason.SNAPSHOT_PENDING,)
                        if self._snapshot_service is not None:
                            self._snapshot_service.trigger_snapshot_build(
                                run=run,
                                upstream_set_hash=up_hash,
                                upstream_tasks=upstream_tasks,
                            )
                    elif snap.state == IntegrationSnapshotState.CONFLICT.value:
                        demote_reasons = (BlockingReason.INTEGRATION_CONFLICT,)
                    elif snap.state == IntegrationSnapshotState.FAILED.value:
                        demote_reasons = (BlockingReason.MANUAL_ACTION,)
                    elif snap.state != IntegrationSnapshotState.READY.value:
                        demote_reasons = (BlockingReason.SNAPSHOT_PENDING,)

                if demote_reasons is not None:
                    async with self._db.write_tx() as tx:
                        if not non_code_ok:
                            await self._workflows_repo.clear_artifact_dependencies(
                                tx,
                                consumer_task_id=task.id,
                                consumer_task_revision=task.revision,
                            )
                        pending_st = transition_task(task.status, TaskStatus.PENDING)
                        next_contract = (
                            task.contract.model_copy(update={"inputs": ()})
                            if not non_code_ok
                            else task.contract
                        )
                        await self._tasks_repo.update_task_status(
                            tx,
                            task.id,
                            expected_version=task.version,
                            status=pending_st,
                            blocking_reasons=demote_reasons,
                            contract=next_contract,
                            now=now,
                        )

            for task in tasks:
                if task.status is not TaskStatus.PENDING:
                    continue
                task_deps = deps_by_task.get(task.id, [])
                all_non_code_ok = True
                bound_artifacts: list[tuple[str, str]] = []
                for dep in task_deps:
                    if dep.condition is DependencyCondition.CODE:
                        continue
                    ok, matched = await self._check_dependency_satisfaction(dep, tasks_by_id)
                    if not ok:
                        all_non_code_ok = False
                        break
                    if matched is not None:
                        bound_artifacts.append(matched)
                if not all_non_code_ok:
                    await self._set_pending_blocking_reasons(
                        task, (BlockingReason.DEPENDENCY,), now=now
                    )
                    continue

                has_code, upstream_tasks, all_code_ok = collect_code_upstream_tasks(
                    task, tasks_by_id, all_deps
                )
                if has_code:
                    if not all_code_ok:
                        await self._set_pending_blocking_reasons(
                            task, (BlockingReason.DEPENDENCY,), now=now
                        )
                        continue
                    up_hash, _inputs, _map = await compute_upstream_inputs_for_tasks(
                        run_base_sha=run.base_sha,
                        upstream_tasks=upstream_tasks,
                        tasks_repo=self._tasks_repo,
                    )
                    snap = (
                        None
                        if self._snapshots_repo is None
                        else await self._snapshots_repo.find_reusable_snapshot(run.id, up_hash)
                    )
                    if snap is None:
                        await self._set_pending_blocking_reasons(
                            task, (BlockingReason.SNAPSHOT_PENDING,), now=now
                        )
                        if self._snapshot_service is not None:
                            self._snapshot_service.trigger_snapshot_build(
                                run=run,
                                upstream_set_hash=up_hash,
                                upstream_tasks=upstream_tasks,
                            )
                        continue
                    if snap.state == IntegrationSnapshotState.BUILDING.value:
                        await self._set_pending_blocking_reasons(
                            task, (BlockingReason.SNAPSHOT_PENDING,), now=now
                        )
                        continue
                    if snap.state == IntegrationSnapshotState.CONFLICT.value:
                        await self._set_pending_blocking_reasons(
                            task, (BlockingReason.INTEGRATION_CONFLICT,), now=now
                        )
                        continue
                    if snap.state == IntegrationSnapshotState.FAILED.value:
                        await self._set_pending_blocking_reasons(
                            task, (BlockingReason.MANUAL_ACTION,), now=now
                        )
                        continue
                    if snap.state != IntegrationSnapshotState.READY.value:
                        await self._set_pending_blocking_reasons(
                            task, (BlockingReason.SNAPSHOT_PENDING,), now=now
                        )
                        continue

                async with self._db.write_tx() as tx:
                    next_contract = task.contract
                    if bound_artifacts:
                        existing_refs = {(i.artifact_id, i.sha256) for i in next_contract.inputs}
                        new_inputs = list(next_contract.inputs)
                        for art_id, art_sha in bound_artifacts:
                            await self._workflows_repo.record_artifact_dependency(
                                tx,
                                run_id=run.id,
                                consumer_task_id=task.id,
                                consumer_task_revision=task.revision,
                                artifact_id=art_id,
                                expected_hash=art_sha,
                                usage_type="input",
                                now=now,
                            )
                            if (art_id, art_sha) not in existing_refs:
                                new_inputs.append(TaskInputRef(artifact_id=art_id, sha256=art_sha))
                                existing_refs.add((art_id, art_sha))
                        next_contract = next_contract.model_copy(
                            update={"inputs": tuple(new_inputs)}
                        )
                    ready_status = transition_task(task.status, TaskStatus.READY)
                    await self._tasks_repo.update_task_status(
                        tx,
                        task.id,
                        expected_version=task.version,
                        status=ready_status,
                        blocking_reasons=(),
                        contract=next_contract,
                        ready_at=now,
                        now=now,
                    )
                unlocked += 1
        return unlocked

    async def tick_schedule(self) -> list[AttemptRecord]:
        """Evaluate DAG readiness, reserve admitted candidates atomically, and dispatch."""
        async with self._schedule_lock:
            await self.evaluate_dependencies_and_ready()

            estop = await self._settings_repo.get_emergency_stop()
            cfg = self._config_getter()
            halted = self._admission_halted_getter()
            runtime_ready = (
                self._runtime_ready_getter()
                and halted is None
                and not self._broker.collector_overloaded
            )
            account_ready = self._account_ready_getter()

            all_projects = {p.id: p for p in await self._projects_repo.list_projects()}
            all_runs = {r.id: r for r in await self._projects_repo.list_runs()}
            all_tasks = await self._tasks_repo.list_tasks()

            active_attempts: list[ActiveAttemptInfo] = []
            for task in all_tasks:
                active_att = await self._tasks_repo.get_active_attempt_for_task(task.id)
                if active_att is not None:
                    active_attempts.append(
                        ActiveAttemptInfo(
                            attempt_id=active_att.id,
                            task_id=task.id,
                            project_id=task.project_id,
                            run_id=task.run_id,
                            profile_id=task.profile_id,
                            kind="managed",
                            is_review=task.type is TaskType.REVIEW,
                        )
                    )

            if self._active_native_children_getter is not None:
                active_attempts.extend(self._active_native_children_getter())
            if self._active_supervisor_attempts_getter is not None:
                active_attempts.extend(self._active_supervisor_attempts_getter())

            repo_identities = {p.repo_identity for p in all_projects.values()}
            active_reservations: list[ActivePathReservation] = []
            for repo_id in repo_identities:
                for res in await self._leases_repo.list_active_path_reservations(repo_id):
                    active_reservations.append(
                        ActivePathReservation(
                            repo_identity=res.repo_identity,
                            canonical_scope=res.canonical_scope,
                            access_mode=PathAccessMode(res.access_mode),
                            run_id=res.run_id,
                            task_id=res.task_id,
                        )
                    )

            sandbox_ok = self._dispatcher.is_runtime_sandbox_supported()
            quota_exhausted = (
                self._quota_exhausted_getter()
                if self._quota_exhausted_getter is not None
                else False
            )
            caps = self._capabilities_getter() if self._capabilities_getter is not None else None
            limits_entry = (
                caps.entries.get("nativeDelegation.enforceLimits") if caps is not None else None
            )
            native_limits_enforceable = (
                limits_entry is not None and limits_entry.state is CapabilityState.SUPPORTED
            )
            isolated_no_native_available = (
                self._isolated_no_native_adapter_available_getter()
                if self._isolated_no_native_adapter_available_getter is not None
                else True
            )
            candidates: list[SchedulerCandidateTask] = []
            for task in all_tasks:
                if task.status is not TaskStatus.READY:
                    continue
                run = all_runs.get(task.run_id)
                proj = all_projects.get(task.project_id)
                # P1 manual single-task runs (definition_id is None) dispatch explicitly via API.
                if run is None or proj is None or run.definition_id is None:
                    continue
                ledgers = await self._budget_service.get_ledgers_for_task(
                    project_id=proj.id,
                    run_id=run.id,
                    task_id=task.id,
                )
                ready_dt = task.ready_at or task.created_at
                norm_writes = tuple(
                    normalize_scope_pattern(p) for p in task.contract.scope.write_paths
                )
                raw_max = run.policy_overrides.get("maxActiveTasks")
                run_max_active = (
                    raw_max if isinstance(raw_max, int) and not isinstance(raw_max, bool) else 3
                )
                allow_overlap = bool(run.policy_overrides.get("allowScopeOverlapOverride", False))
                eff_policy = (
                    self._policy_for_run_task_getter(proj, run, task)
                    if self._policy_for_run_task_getter is not None
                    else compute_effective_policy_for_run_task(cfg.policy, proj, run, task)
                )
                effective_run_status = (
                    RunStatus.PAUSED
                    if (
                        self._alert_auto_pause_getter is not None
                        and self._alert_auto_pause_getter(run.id)
                    )
                    else run.status
                )
                native_delegation_allowed = bool(
                    task.contract.native_delegation.allowed
                    and cfg.multi_agent.default_mode != "external"
                )
                candidates.append(
                    SchedulerCandidateTask(
                        task_id=task.id,
                        logical_key=task.logical_key,
                        project_id=proj.id,
                        project_trusted=proj.trust_status is TrustStatus.TRUSTED,
                        repo_identity=proj.repo_identity,
                        run_id=run.id,
                        run_status=effective_run_status,
                        task_status=task.status,
                        task_revision=task.revision,
                        priority=task.contract.priority,
                        ready_at_ms=int(ready_dt.timestamp() * 1000),
                        profile_id=task.profile_id,
                        run_max_active=max(1, run_max_active),
                        workspace_mode=task.contract.scope.workspace_mode,
                        write_paths=norm_writes,
                        allow_scope_overlap_override=allow_overlap,
                        is_review_task=task.type is TaskType.REVIEW,
                        has_active_or_reconciling_attempt=any(
                            a.task_id == task.id for a in active_attempts
                        ),
                        manual_action_required=(
                            BlockingReason.MANUAL_ACTION in task.blocking_reasons
                            or task.affected_attempt_id is not None
                        ),
                        quota_exhausted=quota_exhausted,
                        allow_write=eff_policy.allow_write,
                        runtime_sandbox_supported=sandbox_ok,
                        scope_enforcement=eff_policy.scope_enforcement,
                        native_delegation_allowed=native_delegation_allowed,
                        native_delegation_limits_enforceable=native_limits_enforceable,
                        budget_ledgers=tuple(to_core_ledger(rec) for rec in ledgers),
                    )
                )

            now = datetime.now(UTC)
            snapshot = SchedulerSnapshot(
                now_ms=int(now.timestamp() * 1000),
                emergency_stop_active=estop.active,
                runtime_ready=runtime_ready,
                account_ready=account_ready,
                max_active_managed_attempts=cfg.scheduler.max_active_managed_attempts,
                max_active_per_project=cfg.scheduler.max_active_per_project,
                max_supervisor_attempts=cfg.scheduler.max_supervisor_attempts,
                max_native_concurrent_threads_per_session=(
                    cfg.multi_agent.max_native_concurrent_threads_per_session
                ),
                host_native_delegation_enabled=cfg.multi_agent.native_delegation_default,
                isolated_no_native_adapter_available=isolated_no_native_available,
                admission_headroom_percent=cfg.budget.admission_headroom_percent,
                unknown_usage_tolerance=cfg.budget.unknown_usage_tolerance,
                active_attempts=tuple(active_attempts),
                active_reservations=tuple(active_reservations),
                candidates=tuple(candidates),
            )
            admitted = select_next_candidates(snapshot)
            reserved_items: list[tuple[AttemptRecord, str, str, int]] = []
            for cand in admitted:
                res_item = await self._atomic_reserve_candidate(cand)
                if res_item is not None:
                    reserved_items.append(res_item)

        dispatched: list[AttemptRecord] = []
        if not reserved_items:
            return dispatched

        await asyncio.gather(
            *(
                self._dispatch_reserved_safe(
                    attempt.id,
                    op_id=op_id,
                    lease_id=lease_id,
                    lease_generation=lease_gen,
                )
                for attempt, op_id, lease_id, lease_gen in reserved_items
            )
        )
        return [attempt for attempt, _, _, _ in reserved_items]

    async def _atomic_reserve_candidate(
        self,
        cand: SchedulerCandidateTask,
    ) -> tuple[AttemptRecord, str, str, int] | None:
        """Atomically reserve task, lease, path reservations, slot, and attempt in one tx."""
        now = datetime.now(UTC)
        attempt_id = new_ulid("att")
        op_id = new_ulid("op")
        gen = max(1, self._connection_generation_getter())
        try:
            async with self._db.write_tx() as tx:
                task = await self._tasks_repo.get_task(cand.task_id)
                run = await self._projects_repo.get_run(cand.run_id)
                project = await self._projects_repo.get_project(cand.project_id)
                if (
                    task is None
                    or run is None
                    or project is None
                    or task.status is not TaskStatus.READY
                    or run.status is not RunStatus.RUNNING
                ):
                    return None
                prior = await self._tasks_repo.list_attempts_for_task(task.id)
                attempt_no = len(prior) + 1

                # AC-60: resolve condition='code' snapshot base_sha inside reservation tx.
                effective_base_sha = run.base_sha
                run_tasks = await self._tasks_repo.list_tasks(run_id=run.id)
                all_deps = await self._workflows_repo.list_task_dependencies(run.id)
                has_code, upstream_tasks, all_code_ok = collect_code_upstream_tasks(
                    task, {t.id: t for t in run_tasks}, all_deps
                )
                if has_code:
                    if not all_code_ok or self._snapshots_repo is None:
                        raise StateConflictError(
                            f"Task '{task.id}' requires READY integration snapshot",
                            details={"blockingReason": BlockingReason.SNAPSHOT_PENDING.value},
                        )
                    up_hash, _inputs, _map = await compute_upstream_inputs_for_tasks(
                        run_base_sha=run.base_sha,
                        upstream_tasks=upstream_tasks,
                        tasks_repo=self._tasks_repo,
                    )
                    snap = await self._snapshots_repo.find_reusable_snapshot(run.id, up_hash)
                    if (
                        snap is None
                        or snap.state != IntegrationSnapshotState.READY.value
                        or snap.snapshot_sha is None
                    ):
                        raise StateConflictError(
                            f"Task '{task.id}' snapshot is not READY",
                            details={"blockingReason": BlockingReason.SNAPSHOT_PENDING.value},
                        )
                    effective_base_sha = snap.snapshot_sha

                handoff_bundle_id: str | None = None
                inherited_budget_tokens: int | None = None
                effective_wall_seconds = task.contract.budget.max_wall_time_seconds
                if self._handoffs_repo is not None:
                    handoffs = await self._handoffs_repo.list_handoffs_for_task(task.id)
                    unbound = next((h for h in reversed(handoffs) if h.to_attempt_id is None), None)
                    if unbound is not None:
                        payload = HandoffBundlePayload.model_validate_json(unbound.bundle_json)
                        handoff_bundle_id = unbound.id
                        inherited_budget_tokens = payload.remaining_budget.tokens_remaining
                        effective_wall_seconds = (
                            payload.remaining_budget.wall_time_remaining_seconds
                        )
                        if effective_wall_seconds <= 0:
                            raise BudgetExceededError(
                                "Task handoff has no remaining wall-time budget"
                            )

                lease = await self._lease_service.acquire_attempt_lease(
                    tx,
                    task_id=task.id,
                    attempt_id=attempt_id,
                    now=now,
                )
                await self._budget_service.reserve_task_slot(
                    tx,
                    project_id=project.id,
                    run_id=run.id,
                    task_id=task.id,
                    now=now,
                )
                reserved_status = transition_task(task.status, TaskStatus.RESERVED)
                updated_task = await self._tasks_repo.update_task_status(
                    tx,
                    task.id,
                    expected_version=task.version,
                    status=reserved_status,
                    now=now,
                )
                agent = await self._tasks_repo.create_agent(
                    tx,
                    project_id=project.id,
                    profile_id=task.profile_id,
                    logical_name=f"worker-{task.id[-6:]}",
                    state="ACTIVE",
                    now=now,
                )
                deadline_at = now + timedelta(seconds=effective_wall_seconds)
                attempt = await self._tasks_repo.create_attempt(
                    tx,
                    attempt_id=attempt_id,
                    task_id=task.id,
                    agent_id=agent.id,
                    attempt_no=attempt_no,
                    base_sha=effective_base_sha,
                    lease_generation=lease.generation,
                    deadline_at=deadline_at,
                    handoff_bundle_id=handoff_bundle_id,
                    inherited_budget_tokens=inherited_budget_tokens,
                    now=now,
                )
                if handoff_bundle_id is not None and self._handoffs_repo is not None:
                    await self._handoffs_repo.bind_target_attempt(
                        tx,
                        handoff_bundle_id,
                        to_attempt_id=attempt.id,
                        to_agent_id=agent.id,
                    )
                # path_reservations.attempt_id references attempts(id) ON DELETE RESTRICT.
                if (
                    task.contract.scope.workspace_mode is WorkspaceMode.ISOLATED_WRITE
                    and cand.write_paths
                ):
                    await self._leases_repo.create_path_reservations(
                        tx,
                        lease_id=lease.id,
                        run_id=run.id,
                        task_id=task.id,
                        attempt_id=attempt.id,
                        repo_identity=project.repo_identity,
                        scopes=cand.write_paths,
                        access_mode=PathAccessMode.WRITE.value,
                        now=now,
                    )
                intent_hash = hashlib.sha256(
                    f"{task.id}:{task.version}:{attempt_no}".encode()
                ).hexdigest()
                await self._journal.record_intent(
                    tx,
                    CommandIntent(
                        operation_id=op_id,
                        idempotency_key=f"sched:{task.id}:{attempt_no}",
                        actor="system:scheduler",
                        target=attempt.id,
                        target_generation=gen,
                        expected_version=updated_task.version,
                        intent_hash=intent_hash,
                        state=CommandState.PENDING,
                        created_at=now,
                        updated_at=now,
                    ),
                )
                await self._audit_repo.append(
                    tx,
                    actor="system:scheduler",
                    action="task.dispatch",
                    target=task.id,
                    reason=f"Scheduled attempt {attempt_no} (lease gen {lease.generation})",
                    operation_id=op_id,
                    created_at=now,
                )
            return attempt, op_id, lease.id, lease.generation
        except DiacheirisiError as exc:
            _LOG.warning(
                "scheduler.reserve_conflict",
                task_id=cand.task_id,
                code=exc.code,
                error=exc.message,
            )
            return None

    async def _dispatch_reserved_safe(
        self,
        attempt_id: str,
        *,
        op_id: str,
        lease_id: str,
        lease_generation: int,
    ) -> None:
        """Invoke DispatchCoordinator in a supervised background task with error logging."""
        try:
            await self._dispatcher.dispatch_reserved_attempt(
                attempt_id,
                op_id=op_id,
                lease_id=lease_id,
                lease_generation=lease_generation,
                setup_reason=self._setup_reason_getter(),
            )
        except DiacheirisiError as exc:
            _LOG.warning(
                "scheduler.dispatch_failed",
                attempt_id=attempt_id,
                code=exc.code,
                error=exc.message,
            )
            self.request_schedule()
