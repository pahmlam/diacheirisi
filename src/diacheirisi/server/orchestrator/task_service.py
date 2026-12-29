"""Manual task lifecycle, optimistic updates, acceptance, and response serialization."""

from __future__ import annotations

import contextlib
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import assert_never

from diacheirisi.core.blocking import TaskBlockingFacts, derive_task_blocking_reasons
from diacheirisi.core.path_scope import normalize_scope_pattern, scopes_overlap
from diacheirisi.core.state_machines import transition_attempt, transition_run, transition_task
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.project_repo import resolve_commit_sha
from diacheirisi.schemas.api import (
    AttemptResponse,
    CreateTaskRequest,
    InterruptTurnRequest,
    TaskActionRequest,
    TaskResponse,
    UpdateTaskRequest,
)
from diacheirisi.schemas.domain import TaskContract
from diacheirisi.schemas.enums import (
    ApprovalState,
    AttemptState,
    BlockingReason,
    IntegrationSnapshotState,
    PathAccessMode,
    RunStatus,
    TaskStatus,
    TrustStatus,
    WorkspaceMode,
)
from diacheirisi.schemas.errors import (
    NotFoundError,
    SetupRequiredError,
    StaleVersionError,
    StateConflictError,
    TurnNotActiveError,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.orchestrator._dispatch_ops import DispatchCoordinator
from diacheirisi.server.orchestrator._p2_post_turn import maybe_complete_pausing_run
from diacheirisi.server.orchestrator._turn_controls import TurnControlService
from diacheirisi.server.orchestrator.budget_service import BudgetService
from diacheirisi.server.orchestrator.lease_service import LeaseService
from diacheirisi.server.orchestrator.snapshot_service import (
    collect_code_upstream_tasks,
    compute_upstream_inputs_for_tasks,
)
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.projects import ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.settings import SettingsRepository
from diacheirisi.store.repos.snapshots import SnapshotRepository
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository
from diacheirisi.store.repos.workflows import WorkflowRepository


def build_task_response(
    task: TaskRecord,
    run: WorkflowRunRecord,
    *,
    active_attempt_id: str | None,
    pending_approval_count: int,
    emergency_stop_active: bool,
    auth_required: bool,
    runtime_degraded: bool,
    untrusted_project: bool = False,
    has_unmet_dependencies: bool = False,
    awaiting_snapshot: bool = False,
    scope_conflict: bool = False,
    integration_conflict: bool = False,
    budget_exhausted: bool = False,
    quota_exhausted: bool = False,
    run_paused: bool = False,
    requires_manual_action: bool = False,
) -> TaskResponse:
    """Serialize TaskRecord and dynamically derived blocking reasons into TaskResponse."""
    reasons = derive_task_blocking_reasons(
        TaskBlockingFacts(
            status=task.status,
            has_unmet_dependencies=has_unmet_dependencies,
            awaiting_snapshot=awaiting_snapshot,
            pending_approval_count=pending_approval_count,
            auth_required=auth_required,
            scope_conflict=scope_conflict,
            integration_conflict=integration_conflict,
            budget_exhausted=budget_exhausted,
            quota_exhausted=quota_exhausted,
            run_paused=run_paused,
            emergency_stop_active=emergency_stop_active,
            requires_manual_action=untrusted_project or requires_manual_action,
            runtime_degraded=runtime_degraded,
        )
    )
    return TaskResponse(
        id=task.id,
        run_id=run.id,
        run_status=run.status,
        revision=task.revision,
        version=task.version,
        title=task.title,
        type=task.type,
        objective=task.objective,
        status=task.status,
        blocking_reasons=reasons,
        active_attempt_id=active_attempt_id,
        created_at=task.created_at,
        updated_at=task.updated_at,
    )


async def build_attempt_response(
    attempt: AttemptRecord,
    runtime_repo: RuntimeRepository,
) -> AttemptResponse:
    """Build AttemptResponse including active thread binding and latest turn info."""
    binding = await runtime_repo.get_active_binding_for_attempt(attempt.id)
    turns = await runtime_repo.list_turns_for_attempt(attempt.id)
    latest_turn = turns[-1] if turns else None
    active_turn_id: str | None = None
    if latest_turn is not None:
        active_turn_id = latest_turn.codex_turn_id or latest_turn.id
    return AttemptResponse(
        id=attempt.id,
        task_id=attempt.task_id,
        agent_id=attempt.agent_id,
        attempt_no=attempt.attempt_no,
        state=attempt.state,
        lease_generation=attempt.lease_generation,
        workspace_id=attempt.workspace_id,
        base_sha=attempt.base_sha,
        thread_id=binding.thread_id if binding is not None else None,
        active_turn_id=active_turn_id,
        active_turn_status=latest_turn.normalized_status if latest_turn is not None else None,
        failure_code=attempt.failure_code,
        handoff_bundle_id=attempt.handoff_bundle_id,
        inherited_budget_tokens=attempt.inherited_budget_tokens,
        created_at=attempt.created_at,
        updated_at=attempt.updated_at,
    )


class TaskLifecycleService:
    """Manages P1 manual task creation, updates, lifecycle actions, and acceptance."""

    def __init__(
        self,
        *,
        db: Database,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        runtime_repo: RuntimeRepository,
        approvals_repo: ApprovalRepository,
        settings_repo: SettingsRepository,
        audit_repo: AuditRepository,
        broker: EventBroker,
        git: GitCli,
        dispatcher: DispatchCoordinator,
        turn_controls: TurnControlService,
        auth_required_getter: Callable[[], bool],
        admission_halted_getter: Callable[[], str | None],
        setup_reason_getter: Callable[[], str | None],
        lease_service: LeaseService | None = None,
        budget_service: BudgetService | None = None,
        scheduler_wakeup_cb: Callable[[], None] | None = None,
        quota_exhausted_getter: Callable[[], bool] | None = None,
        alert_auto_pause_getter: Callable[[str | None], bool] | None = None,
    ) -> None:
        """Initialize task lifecycle service with store and dispatch coordinators."""
        self._db = db
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._runtime_repo = runtime_repo
        self._approvals_repo = approvals_repo
        self._settings_repo = settings_repo
        self._audit_repo = audit_repo
        self._broker = broker
        self._git = git
        self._dispatcher = dispatcher
        self._turn_controls = turn_controls
        self._auth_required_getter = auth_required_getter
        self._admission_halted_getter = admission_halted_getter
        self._setup_reason_getter = setup_reason_getter
        self._lease_service = lease_service
        self._budget_service = budget_service
        self._scheduler_wakeup_cb = scheduler_wakeup_cb
        self._quota_exhausted_getter = quota_exhausted_getter
        self._alert_auto_pause_getter = alert_auto_pause_getter
        self._workflows_repo: WorkflowRepository | None = None
        self._snapshots_repo: SnapshotRepository | None = None
        self._handoff_cb: Callable[[str, str, str], Awaitable[object]] | None = None
        self._invalidate_downstream_cb: (
            Callable[[str, Sequence[str], Sequence[str], str, str | None], Awaitable[object]] | None
        ) = None

    def set_scheduler_wakeup_cb(self, cb: Callable[[], None]) -> None:
        """Register scheduler wakeup hook for DAG task state transitions."""
        self._scheduler_wakeup_cb = cb

    def bind_p3_services(
        self,
        *,
        workflows_repo: WorkflowRepository,
        snapshots_repo: SnapshotRepository,
        handoff_cb: Callable[[str, str, str], Awaitable[object]],
        invalidate_downstream_cb: Callable[
            [str, Sequence[str], Sequence[str], str, str | None], Awaitable[object]
        ],
    ) -> None:
        """Bind Phase 3 snapshot, handoff, and stale invalidation hooks."""
        self._workflows_repo = workflows_repo
        self._snapshots_repo = snapshots_repo
        self._handoff_cb = handoff_cb
        self._invalidate_downstream_cb = invalidate_downstream_cb

    def bind_p4_hooks(
        self,
        *,
        quota_exhausted_getter: Callable[[], bool] | None = None,
        alert_auto_pause_getter: Callable[[str | None], bool] | None = None,
    ) -> None:
        """Bind Phase 4 quota and alert auto-pause getters."""
        if quota_exhausted_getter is not None:
            self._quota_exhausted_getter = quota_exhausted_getter
        if alert_auto_pause_getter is not None:
            self._alert_auto_pause_getter = alert_auto_pause_getter

    async def create_manual_task(
        self, project_id: str, req: CreateTaskRequest, *, actor: str
    ) -> TaskResponse:
        """Create a manual task inside a single-task workflow run container (P1)."""
        project = await self._projects_repo.get_project(project_id)
        if project is None:
            raise NotFoundError(f"Project '{project_id}' not found")
        base_ref = req.base_ref or project.default_base_ref
        base_sha = await resolve_commit_sha(self._git, Path(project.canonical_root), base_ref)
        run_id = new_ulid("run")
        task_id = new_ulid("task")
        contract = TaskContract(
            id=task_id,
            workflow_run_id=run_id,
            revision=1,
            title=req.title,
            type=req.type,
            objective=req.objective,
            agent_profile_id=req.agent_profile_id,
            scope=req.scope,
            priority=req.priority,
            budget=req.budget,
            status=TaskStatus.READY,
        )
        async with self._db.write_tx() as tx:
            await self._tasks_repo.ensure_profile(
                tx,
                profile_id=req.agent_profile_id,
                name="default",
                version=1,
                role="worker",
                instructions="Follow task contract and stay within allowed writePaths.",
            )
            goal = await self._projects_repo.create_goal(
                tx, project_id=project.id, user_request=req.objective
            )
            run = await self._projects_repo.create_run(
                tx,
                run_id=run_id,
                project_id=project.id,
                goal_id=goal.id,
                base_sha=base_sha,
                target_ref=base_ref,
                approval_profile=project.approval_profile,
                status=RunStatus.RUNNING,
            )
            task = await self._tasks_repo.create_task(tx, project_id=project.id, contract=contract)
            await self._audit_repo.append(
                tx, actor=actor, action="task.create", target=task.id, reason=req.title
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="task.created",
                source="orchestrator.runtime",
                scope=EventScope(project_id=project.id, run_id=run.id, task_id=task.id),
                payload={"title": task.title, "status": task.status.value},
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return await self.get_task_response(task.id)

    async def get_task_response(self, task_id: str) -> TaskResponse:
        """Fetch TaskResponse with dynamically derived blocking reasons."""
        task = await self._tasks_repo.get_task(task_id)
        if task is None:
            raise NotFoundError(f"Task '{task_id}' not found")
        run = await self._projects_repo.get_run(task.run_id)
        project = await self._projects_repo.get_project(task.project_id)
        if run is None or project is None:
            raise NotFoundError(f"Run or project missing for task '{task_id}'")
        active_attempt = await self._tasks_repo.get_active_attempt_for_task(task.id)
        estop = await self._settings_repo.get_emergency_stop()
        pending_approvals = await self._approvals_repo.list_approvals(state=ApprovalState.PENDING)
        transient_budget = False
        transient_scope = False
        transient_manual = False
        if task.status is TaskStatus.READY and run.definition_id is not None:
            if run.status not in {RunStatus.RUNNING, RunStatus.PAUSING, RunStatus.PAUSED}:
                transient_manual = True
            if self._budget_service is not None:
                adm = await self._budget_service.check_admission_budget(
                    project_id=project.id,
                    run_id=run.id,
                    task_id=task.id,
                    exclude_slots=True,
                )
                transient_budget = not adm.allowed
            if (
                self._lease_service is not None
                and task.contract.scope.workspace_mode is WorkspaceMode.ISOLATED_WRITE
                and not bool(run.policy_overrides.get("allowScopeOverlapOverride", False))
            ):
                active_res = await self._lease_service.list_active_path_reservations(
                    project.repo_identity
                )
                has_excl = any(
                    r.access_mode == PathAccessMode.EXCLUSIVE_INTEGRATION.value for r in active_res
                )
                active_writes = [
                    r.canonical_scope
                    for r in active_res
                    if r.access_mode == PathAccessMode.WRITE.value
                ]
                norm_writes = tuple(
                    normalize_scope_pattern(p) for p in task.contract.scope.write_paths
                )
                transient_scope = has_excl or (
                    bool(active_writes)
                    and bool(norm_writes)
                    and scopes_overlap(norm_writes, active_writes)
                )
        awaiting_snapshot = BlockingReason.SNAPSHOT_PENDING in task.blocking_reasons
        if (
            run.definition_id is not None
            and task.status is TaskStatus.PENDING
            and self._workflows_repo is not None
            and self._snapshots_repo is not None
        ):
            run_tasks = await self._tasks_repo.list_tasks(run_id=run.id)
            all_deps = await self._workflows_repo.list_task_dependencies(run.id)
            has_code, upstream_tasks, all_code_ok = collect_code_upstream_tasks(
                task, {t.id: t for t in run_tasks}, all_deps
            )
            if has_code and all_code_ok:
                up_hash, _inputs, _map = await compute_upstream_inputs_for_tasks(
                    run_base_sha=run.base_sha,
                    upstream_tasks=upstream_tasks,
                    tasks_repo=self._tasks_repo,
                )
                snap = await self._snapshots_repo.find_reusable_snapshot(run.id, up_hash)
                ready_snap_exists = (
                    snap is not None
                    and snap.state == IntegrationSnapshotState.READY.value
                    and snap.snapshot_sha is not None
                )
                awaiting_snapshot = awaiting_snapshot or not ready_snap_exists

        return build_task_response(
            task,
            run,
            active_attempt_id=active_attempt.id if active_attempt else None,
            pending_approval_count=len(pending_approvals),
            emergency_stop_active=estop.active,
            auth_required=self._auth_required_getter(),
            runtime_degraded=self._admission_halted_getter() is not None,
            untrusted_project=project.trust_status is not TrustStatus.TRUSTED,
            has_unmet_dependencies=task.status in {TaskStatus.PENDING, TaskStatus.STALE},
            awaiting_snapshot=awaiting_snapshot,
            scope_conflict=(
                transient_scope
                or BlockingReason.SCOPE_CONFLICT in task.blocking_reasons
                or BlockingReason.SCOPE_CONFLICT in run.blocking_reasons
            ),
            integration_conflict=(
                BlockingReason.INTEGRATION_CONFLICT in task.blocking_reasons
                or BlockingReason.INTEGRATION_CONFLICT in run.blocking_reasons
            ),
            budget_exhausted=(
                transient_budget
                or BlockingReason.BUDGET in task.blocking_reasons
                or BlockingReason.BUDGET in run.blocking_reasons
            ),
            quota_exhausted=(
                self._quota_exhausted_getter()
                if self._quota_exhausted_getter is not None
                else False
            ),
            run_paused=(
                run.status in {RunStatus.PAUSING, RunStatus.PAUSED}
                or (
                    self._alert_auto_pause_getter is not None
                    and self._alert_auto_pause_getter(run.id)
                )
            ),
            requires_manual_action=(
                transient_manual
                or task.affected_attempt_id is not None
                or BlockingReason.MANUAL_ACTION in task.blocking_reasons
            ),
        )

    async def update_manual_task(
        self, task_id: str, req: UpdateTaskRequest, *, expected_version: int, actor: str
    ) -> TaskResponse:
        """Update an un-dispatched task contract with optimistic version checking."""
        task = await self._tasks_repo.get_task(task_id)
        if task is None:
            raise NotFoundError(f"Task '{task_id}' not found")
        if task.status not in {TaskStatus.PENDING, TaskStatus.READY}:
            raise StateConflictError(
                f"Task '{task_id}' cannot be edited in state '{task.status.value}'"
            )
        next_contract = task.contract.model_copy(
            update={
                "revision": task.contract.revision + 1,
                "title": req.title or task.contract.title,
                "objective": req.objective or task.contract.objective,
                "scope": req.scope or task.contract.scope,
                "budget": req.budget or task.contract.budget,
                "priority": task.contract.priority if req.priority is None else req.priority,
            }
        )
        async with self._db.write_tx() as tx:
            await self._tasks_repo.update_task_status(
                tx,
                task.id,
                expected_version=expected_version,
                status=task.status,
                contract=next_contract,
            )
            await self._audit_repo.append(
                tx, actor=actor, action="task.update", target=task.id, reason="Updated contract"
            )
        return await self.get_task_response(task.id)

    async def task_action(
        self,
        task_id: str,
        req: TaskActionRequest,
        *,
        expected_version: int,
        actor: str,
        idempotency_key: str,
    ) -> TaskResponse:
        """Execute a P1 task action (dispatch, retry, cancel, revalidate, accept, skip)."""
        task = await self._tasks_repo.get_task(task_id)
        if task is None:
            raise NotFoundError(f"Task '{task_id}' not found")
        if task.version != expected_version:
            raise StaleVersionError(
                f"Task '{task_id}' version mismatch",
                details={"currentVersion": task.version},
            )
        match req.action:
            case "dispatch" | "retry":
                estop = await self._settings_repo.get_emergency_stop()
                await self._dispatcher.dispatch_task(
                    task_id,
                    expected_version=expected_version,
                    actor=actor,
                    idempotency_key=idempotency_key,
                    emergency_stop_active=estop.active,
                    admission_halted_reason=self._admission_halted_getter(),
                    setup_reason=self._setup_reason_getter(),
                )
            case "revalidate":
                gate_res = await self._turn_controls.run_manual_scope_gate(task, actor=actor)
                if not gate_res.passed:
                    raise StateConflictError(
                        "Manual scope gate failed",
                        details={"violations": [v.path for v in gate_res.violations]},
                    )
            case "accept":
                await self._accept_task(task, actor=actor)
            case "cancel":
                await self._cancel_task(task, actor=actor, reason=req.reason or "User cancelled")
            case "skip":
                next_state = transition_task(task.status, TaskStatus.SKIPPED)
                async with self._db.write_tx() as tx:
                    await self._tasks_repo.update_task_status(
                        tx, task.id, expected_version=task.version, status=next_state
                    )
                    await self._audit_repo.append(
                        tx,
                        actor=actor,
                        action="task.skip",
                        target=task.id,
                        reason=req.reason or "skip",
                    )
            case "handoff":
                if self._handoff_cb is None:
                    raise StateConflictError("Handoff service is not configured")
                await self._handoff_cb(task.id, req.reason or "Manual task handoff", actor)
            case _ as unreachable:
                assert_never(unreachable)
        if req.action in {"accept", "cancel", "skip"} and self._scheduler_wakeup_cb is not None:
            self._scheduler_wakeup_cb()
        return await self.get_task_response(task_id)

    async def _accept_task(self, task: TaskRecord, *, actor: str) -> None:
        """Verify scope gate and transition validated task + attempt + run to COMPLETED."""
        if task.status not in {
            TaskStatus.VALIDATING,
            TaskStatus.REVIEWING,
            TaskStatus.AWAITING_ACCEPTANCE,
        }:
            raise StateConflictError(
                f"Task '{task.id}' cannot be accepted in state '{task.status.value}'"
            )
        attempts = await self._tasks_repo.list_attempts_for_task(task.id)
        latest = attempts[-1] if attempts else None
        if latest is None or latest.state not in {
            AttemptState.EXECUTION_ENDED,
            AttemptState.VALIDATED,
        }:
            state_label = latest.state.value if latest is not None else "NONE"
            raise StateConflictError(
                f"Task '{task.id}' cannot be accepted; latest attempt state is '{state_label}'"
            )
        gate_res = await self._turn_controls.run_manual_scope_gate(task, actor=actor)
        if not gate_res.passed:
            raise StateConflictError(
                "Cannot accept task with scope gate violations",
                details={"violations": [v.path for v in gate_res.violations]},
            )
        run = await self._projects_repo.get_run(task.run_id)
        async with self._db.write_tx() as tx:
            cur_task = task
            for step in (
                TaskStatus.REVIEWING,
                TaskStatus.AWAITING_ACCEPTANCE,
                TaskStatus.COMPLETED,
            ):
                if cur_task.status in {
                    TaskStatus.VALIDATING,
                    TaskStatus.REVIEWING,
                    TaskStatus.AWAITING_ACCEPTANCE,
                }:
                    try:
                        nxt = transition_task(cur_task.status, step)
                        cur_task = await self._tasks_repo.update_task_status(
                            tx, cur_task.id, expected_version=cur_task.version, status=nxt
                        )
                    except StateConflictError:
                        continue
            if latest.state is AttemptState.EXECUTION_ENDED:
                val_att = transition_attempt(latest.state, AttemptState.VALIDATED)
                latest = await self._tasks_repo.update_attempt_state(tx, latest.id, state=val_att)
            if latest.state is AttemptState.VALIDATED:
                acc_att = transition_attempt(latest.state, AttemptState.ACCEPTED)
                await self._tasks_repo.update_attempt_state(tx, latest.id, state=acc_att)
                await self._runtime_repo.release_thread_binding(tx, latest.id)
                if self._lease_service is not None:
                    released = await self._lease_service.release_attempt_lease(
                        tx, task_id=task.id, attempt_id=latest.id
                    )
                    if released and self._budget_service is not None:
                        await self._budget_service.release_task_slot(
                            tx, project_id=task.project_id, run_id=task.run_id
                        )
            if run is not None and run.status is RunStatus.RUNNING:
                if run.definition_id is None:
                    await_run = transition_run(run.status, RunStatus.AWAITING_ACCEPTANCE)
                    run = await self._projects_repo.update_run_status(
                        tx, run.id, expected_version=run.version, status=await_run
                    )
                    done_run = transition_run(run.status, RunStatus.COMPLETED)
                    await self._projects_repo.update_run_status(
                        tx, run.id, expected_version=run.version, status=done_run
                    )
                else:
                    run_tasks = await self._tasks_repo.list_tasks(run_id=run.id)
                    if run_tasks and all(
                        (t.id == task.id) or t.status in {TaskStatus.COMPLETED, TaskStatus.SKIPPED}
                        for t in run_tasks
                    ):
                        await_run = transition_run(run.status, RunStatus.AWAITING_ACCEPTANCE)
                        await self._projects_repo.update_run_status(
                            tx, run.id, expected_version=run.version, status=await_run
                        )
            await self._audit_repo.append(
                tx, actor=actor, action="task.accept", target=task.id, reason="Manual acceptance"
            )
        if (
            self._invalidate_downstream_cb is not None
            and run is not None
            and run.definition_id is not None
        ):
            prior_consumed = latest.attempt_no > 1
            if not prior_consumed and self._snapshots_repo is not None:
                snaps = await self._snapshots_repo.list_snapshots_for_run(run.id)
                prior_consumed = any(
                    task.id in s.upstream_task_ids
                    and s.state != IntegrationSnapshotState.STALE.value
                    for s in snaps
                )
            if prior_consumed:
                await self._invalidate_downstream_cb(
                    run.id,
                    (task.id,),
                    (),
                    f"upstream_task_{task.id}_reaccepted",
                    latest.id,
                )

    async def _cancel_task(self, task: TaskRecord, *, actor: str, reason: str) -> None:
        """Cancel a task and interrupt any active attempt turn."""
        active = await self._tasks_repo.get_active_attempt_for_task(task.id)
        if active is not None:
            with contextlib.suppress(TurnNotActiveError, SetupRequiredError):
                await self._turn_controls.interrupt_attempt(
                    active.id, InterruptTurnRequest(reason=reason), actor=actor
                )
        async with self._db.write_tx() as tx:
            cancelling = transition_task(task.status, TaskStatus.CANCELLING)
            t_mid = await self._tasks_repo.update_task_status(
                tx, task.id, expected_version=task.version, status=cancelling
            )
            cancelled = transition_task(t_mid.status, TaskStatus.CANCELLED)
            await self._tasks_repo.update_task_status(
                tx, t_mid.id, expected_version=t_mid.version, status=cancelled
            )
            await self._audit_repo.append(
                tx, actor=actor, action="task.cancel", target=task.id, reason=reason
            )
            if active is not None:
                latest_att = await self._tasks_repo.get_attempt(active.id)
                was_active = latest_att is not None and latest_att.state in {
                    AttemptState.CREATED,
                    AttemptState.DISPATCHING,
                    AttemptState.ACTIVE,
                    AttemptState.STOP_REQUESTED,
                    AttemptState.RECONCILING,
                }
                if latest_att is not None and was_active:
                    cancelled_att = transition_attempt(latest_att.state, AttemptState.CANCELLED)
                    await self._tasks_repo.update_attempt_state(
                        tx, latest_att.id, state=cancelled_att, failure_code="TASK_CANCELLED"
                    )
                await self._runtime_repo.release_thread_binding(tx, active.id)
                released = False
                if self._lease_service is not None:
                    released = await self._lease_service.release_attempt_lease(
                        tx, task_id=task.id, attempt_id=active.id
                    )
                elif was_active:
                    released = True
                if released and self._budget_service is not None:
                    await self._budget_service.release_task_slot(
                        tx, project_id=task.project_id, run_id=task.run_id
                    )
        await maybe_complete_pausing_run(
            db=self._db,
            projects_repo=self._projects_repo,
            tasks_repo=self._tasks_repo,
            broker=self._broker,
            run_id=task.run_id,
        )
