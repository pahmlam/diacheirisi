"""STALE invalidation propagation, stale-resolve, and approval-gated replanning (§5.3)."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from typing import Literal

from diacheirisi.core.dag import compute_workflow_hash
from diacheirisi.core.invalidation import (
    InvalidationEdge,
    InvalidationPlan,
    InvalidationSnapshotNode,
    InvalidationTaskNode,
    propagate_stale_invalidation,
)
from diacheirisi.core.plan_diff import compute_plan_diff
from diacheirisi.core.policy import (
    EffectivePolicy,
    PolicyLayer,
    evaluate_action,
    intersect_policy_layers,
)
from diacheirisi.core.state_machines import (
    transition_attempt,
    transition_candidate,
    transition_run,
    transition_task,
)
from diacheirisi.schemas.api import InterruptTurnRequest, RunDetailResponse, TaskResponse
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.domain import Project, TaskContract, TaskDependency
from diacheirisi.schemas.enums import (
    AttemptState,
    BlockingReason,
    IntegrationCandidateStatus,
    IntegrationSnapshotState,
    PolicyDecisionKind,
    ReplanChangeKind,
    ReplanProposalStatus,
    ReplanTriggerType,
    RunStatus,
    Severity,
    TaskStatus,
)
from diacheirisi.schemas.errors import (
    NotFoundError,
    SetupRequiredError,
    StateConflictError,
    TurnNotActiveError,
    WorkflowInvalidError,
)
from diacheirisi.schemas.events import EventEnvelope, EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.schemas.planner import PlanDiffResult, ReplanProposalView
from diacheirisi.schemas.workflow import WorkflowDefinition, WorkflowValidationResult
from diacheirisi.server.orchestrator._run_views import (
    is_dependency_satisfied,
    to_replan_proposal_view,
)
from diacheirisi.server.orchestrator._turn_controls import TurnControlService
from diacheirisi.server.orchestrator.budget_service import BudgetService
from diacheirisi.server.orchestrator.lease_service import LeaseService
from diacheirisi.server.orchestrator.planner_service import PlannerService
from diacheirisi.server.orchestrator.scheduler_service import SchedulerService
from diacheirisi.server.orchestrator.snapshot_service import (
    collect_code_upstream_tasks,
    compute_upstream_inputs_for_tasks,
)
from diacheirisi.server.orchestrator.task_service import TaskLifecycleService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.gates import GateRepository
from diacheirisi.store.repos.integration import IntegrationRepository
from diacheirisi.store.repos.plans import PlanRepository
from diacheirisi.store.repos.projects import ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.snapshots import SnapshotRepository
from diacheirisi.store.repos.tasks import TaskRecord, TaskRepository
from diacheirisi.store.repos.workflows import TaskDependencyInput, WorkflowRepository


class ReplanService:
    """Manages downstream STALE invalidation, stale task resolution, and DAG replanning."""

    def __init__(
        self,
        *,
        db: Database,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        workflows_repo: WorkflowRepository,
        plans_repo: PlanRepository,
        snapshots_repo: SnapshotRepository,
        gates_repo: GateRepository,
        integration_repo: IntegrationRepository,
        runtime_repo: RuntimeRepository,
        audit_repo: AuditRepository,
        broker: EventBroker,
        lease_service: LeaseService,
        budget_service: BudgetService,
        planner_service: PlannerService,
        scheduler_service: SchedulerService,
        task_lifecycle: TaskLifecycleService,
        turn_controls: TurnControlService,
        config_getter: Callable[[], DiacheirisiConfig],
        policy_for_run_getter: Callable[[Project, WorkflowRunRecord], EffectivePolicy],
        get_run_detail_cb: Callable[[str], Awaitable[RunDetailResponse]],
        turn_sync_lock: asyncio.Lock,
    ) -> None:
        """Initialize ReplanService with repositories, planner, scheduler, and turn controls."""
        self._db = db
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._workflows_repo = workflows_repo
        self._plans_repo = plans_repo
        self._snapshots_repo = snapshots_repo
        self._gates_repo = gates_repo
        self._integration_repo = integration_repo
        self._runtime_repo = runtime_repo
        self._audit_repo = audit_repo
        self._broker = broker
        self._lease_service = lease_service
        self._budget_service = budget_service
        self._planner_service = planner_service
        self._scheduler_service = scheduler_service
        self._task_lifecycle = task_lifecycle
        self._turn_controls = turn_controls
        self._config_getter = config_getter
        self._policy_for_run_getter = policy_for_run_getter
        self._get_run_detail_cb = get_run_detail_cb
        self._turn_sync_lock = turn_sync_lock

    async def invalidate_downstream(
        self,
        run_id: str,
        *,
        changed_task_ids: Sequence[str] = (),
        changed_artifact_ids: Sequence[str] = (),
        reason: str,
        source_ref: str | None = None,
        actor: str = "system:invalidation",
    ) -> InvalidationPlan:
        """Propagate STALE across downstream tasks, snapshots, and candidates without deletion."""
        run = await self._projects_repo.get_run(run_id)
        if run is None:
            raise NotFoundError(f"Workflow run '{run_id}' not found")

        tasks = await self._tasks_repo.list_tasks(run_id=run_id)
        deps = await self._workflows_repo.list_task_dependencies(run_id)
        snapshots = await self._snapshots_repo.list_snapshots_for_run(run_id)

        task_nodes: list[InvalidationTaskNode] = []
        for task in tasks:
            active_att = await self._tasks_repo.get_active_attempt_for_task(task.id)
            art_deps = await self._workflows_repo.list_artifact_dependencies(
                task.id, consumer_task_revision=task.revision
            )
            bound_ids = tuple(
                sorted(
                    {
                        *(a.artifact_id for a in art_deps),
                        *(i.artifact_id for i in task.contract.inputs),
                    }
                )
            )
            task_nodes.append(
                InvalidationTaskNode(
                    task_id=task.id,
                    logical_key=task.logical_key,
                    status=task.status,
                    active_attempt_id=active_att.id if active_att is not None else None,
                    bound_artifact_ids=bound_ids,
                )
            )

        edge_nodes = [
            InvalidationEdge(
                task_id=d.task_id,
                predecessor_id=d.predecessor_id,
                condition=d.condition,
                optional=d.optional,
            )
            for d in deps
        ]
        snap_nodes = [
            InvalidationSnapshotNode(
                snapshot_id=s.id,
                state=IntegrationSnapshotState(s.state),
                upstream_task_ids=s.upstream_task_ids,
            )
            for s in snapshots
        ]

        plan = propagate_stale_invalidation(
            tasks=task_nodes,
            edges=edge_nodes,
            snapshots=snap_nodes,
            changed_task_ids=changed_task_ids,
            changed_artifact_ids=changed_artifact_ids,
            reason=reason,
        )

        if not (
            plan.stale_snapshot_ids
            or plan.stale_task_ids
            or plan.requeue_pending_task_ids
            or plan.affected_running_task_ids
            or plan.invalidate_candidate
        ):
            return plan

        now = datetime.now(UTC)
        src_ref = source_ref or (changed_task_ids[0] if changed_task_ids else None)
        emitted: list[EventEnvelope] = []

        async with self._db.write_tx() as tx:
            if plan.stale_snapshot_ids:
                await self._snapshots_repo.mark_snapshots_stale(
                    tx, plan.stale_snapshot_ids, reason=reason, now=now
                )
                for snap_id in plan.stale_snapshot_ids:
                    env = await self._broker.emit_in_tx(
                        tx,
                        event_type="snapshot.stale",
                        source="orchestrator.replan",
                        scope=EventScope(project_id=run.project_id, run_id=run.id),
                        payload={"snapshotId": snap_id, "reason": reason},
                        severity=Severity.WARNING,
                    )
                    if env is not None:
                        emitted.append(env)

            for tid in plan.stale_task_ids:
                cur = await self._tasks_repo.get_task(tid)
                if cur is None or cur.status is TaskStatus.STALE:
                    continue
                stale_status = transition_task(cur.status, TaskStatus.STALE)
                task_reason = plan.reasons_by_task.get(tid, reason)
                await self._tasks_repo.update_task_status(
                    tx,
                    cur.id,
                    expected_version=cur.version,
                    status=stale_status,
                    blocking_reasons=(BlockingReason.DEPENDENCY, BlockingReason.MANUAL_ACTION),
                    stale_reason=task_reason,
                    stale_source_ref=src_ref,
                    now=now,
                )
                await self._gates_repo.mark_gate_runs_stale(
                    tx,
                    run_id=run.id,
                    task_id=cur.id,
                    current_candidate_sha=None,
                    reason=task_reason,
                )
                env = await self._broker.emit_in_tx(
                    tx,
                    event_type="task.stale",
                    source="orchestrator.replan",
                    scope=EventScope(project_id=run.project_id, run_id=run.id, task_id=cur.id),
                    payload={"taskId": cur.id, "reason": task_reason, "sourceRef": src_ref},
                    severity=Severity.WARNING,
                )
                if env is not None:
                    emitted.append(env)

            for tid in plan.requeue_pending_task_ids:
                cur = await self._tasks_repo.get_task(tid)
                if cur is None:
                    continue
                await self._workflows_repo.clear_artifact_dependencies(
                    tx, consumer_task_id=cur.id, consumer_task_revision=cur.revision
                )
                cleared_contract = cur.contract.model_copy(update={"inputs": ()})
                pending_status = (
                    transition_task(cur.status, TaskStatus.PENDING)
                    if cur.status is TaskStatus.READY
                    else cur.status
                )
                task_reason = plan.reasons_by_task.get(tid, reason)
                await self._tasks_repo.update_task_status(
                    tx,
                    cur.id,
                    expected_version=cur.version,
                    status=pending_status,
                    blocking_reasons=(BlockingReason.DEPENDENCY,),
                    contract=cleared_contract,
                    stale_reason=task_reason,
                    stale_source_ref=src_ref,
                    now=now,
                )

            for tid in plan.affected_running_task_ids:
                cur = await self._tasks_repo.get_task(tid)
                if cur is None:
                    continue
                active_att = await self._tasks_repo.get_active_attempt_for_task(cur.id)
                task_reason = plan.reasons_by_task.get(tid, reason)
                reasons_set = list(cur.blocking_reasons)
                if BlockingReason.MANUAL_ACTION not in reasons_set:
                    reasons_set.append(BlockingReason.MANUAL_ACTION)
                await self._tasks_repo.update_task_status(
                    tx,
                    cur.id,
                    expected_version=cur.version,
                    status=cur.status,
                    blocking_reasons=tuple(reasons_set),
                    stale_reason=task_reason,
                    stale_source_ref=src_ref,
                    affected_attempt_id=active_att.id if active_att is not None else None,
                    now=now,
                )
                env = await self._broker.emit_in_tx(
                    tx,
                    event_type="task.stale",
                    source="orchestrator.replan",
                    scope=EventScope(
                        project_id=run.project_id,
                        run_id=run.id,
                        task_id=cur.id,
                        attempt_id=active_att.id if active_att is not None else None,
                    ),
                    payload={
                        "taskId": cur.id,
                        "reason": task_reason,
                        "sourceRef": src_ref,
                        "affectedAttemptId": active_att.id if active_att is not None else None,
                    },
                    severity=Severity.WARNING,
                )
                if env is not None:
                    emitted.append(env)

            if plan.invalidate_candidate:
                cand = await self._integration_repo.get_latest_candidate_for_run(run.id)
                if cand is not None and cand.status in {"READY", "ACCEPTED", "CONFLICT"}:
                    stale_cand = transition_candidate(
                        IntegrationCandidateStatus(cand.status),
                        IntegrationCandidateStatus.STALE,
                    )
                    await self._integration_repo.update_candidate(
                        tx,
                        cand.id,
                        expected_version=cand.version,
                        status=stale_cand.value,
                        now=now,
                    )
                    env = await self._broker.emit_in_tx(
                        tx,
                        event_type="candidate.stale",
                        source="orchestrator.replan",
                        scope=EventScope(project_id=run.project_id, run_id=run.id),
                        payload={"candidateId": cand.id, "reason": reason},
                        severity=Severity.WARNING,
                    )
                    if env is not None:
                        emitted.append(env)

            await self._audit_repo.append(
                tx,
                actor=actor,
                action="invalidation.propagated",
                target=run.id,
                reason=reason,
            )

        for env in emitted:
            self._broker.publish_envelope(env)
        return plan

    async def _compute_ready_or_pending_for_task(
        self,
        run: WorkflowRunRecord,
        task: TaskRecord,
    ) -> tuple[TaskStatus, tuple[BlockingReason, ...]]:
        """Determine whether task can immediately enter READY or must wait in PENDING."""
        all_tasks = await self._tasks_repo.list_tasks(run_id=run.id)
        tasks_by_id = {t.id: t for t in all_tasks}
        all_deps = await self._workflows_repo.list_task_dependencies(run.id)
        task_deps = [d for d in all_deps if d.task_id == task.id]
        has_code, upstream_tasks, all_code_ok = collect_code_upstream_tasks(
            task, tasks_by_id, all_deps
        )
        ready_snap_exists = True
        if has_code:
            ready_snap_exists = False
            if all_code_ok:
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
        deps_ok = all(
            is_dependency_satisfied(d, tasks_by_id, ready_snapshot_exists=ready_snap_exists)
            for d in task_deps
        )
        if deps_ok:
            return TaskStatus.READY, ()
        if has_code and all_code_ok and not ready_snap_exists:
            return TaskStatus.PENDING, (BlockingReason.SNAPSHOT_PENDING,)
        return TaskStatus.PENDING, (BlockingReason.DEPENDENCY,)

    async def resolve_stale_task(
        self,
        task_id: str,
        *,
        action: Literal["continue", "restart"],
        reason: str,
        actor: str,
    ) -> TaskResponse:
        """Resolve a STALE or upstream-affected running task via continue or restart."""
        task = await self._tasks_repo.get_task(task_id)
        if task is None:
            raise NotFoundError(f"Task '{task_id}' not found")
        run = await self._projects_repo.get_run(task.run_id)
        if run is None:
            raise NotFoundError(f"Workflow run '{task.run_id}' not found")

        if task.status is not TaskStatus.STALE and task.affected_attempt_id is None:
            raise StateConflictError(
                f"Task '{task_id}' is neither STALE nor flagged with an affected attempt"
            )

        now = datetime.now(UTC)
        if action == "continue":
            if task.status is TaskStatus.STALE:
                target_status, target_reasons = await self._compute_ready_or_pending_for_task(
                    run, task
                )
                next_status = transition_task(task.status, target_status)
                async with self._db.write_tx() as tx:
                    await self._tasks_repo.update_task_status(
                        tx,
                        task.id,
                        expected_version=task.version,
                        status=next_status,
                        blocking_reasons=target_reasons,
                        clear_stale=True,
                        clear_affected_attempt=True,
                        ready_at=now if next_status is TaskStatus.READY else None,
                        now=now,
                    )
                    await self._audit_repo.append(
                        tx,
                        actor=actor,
                        action="task.stale.continue",
                        target=task.id,
                        reason=reason,
                    )
            else:
                cleaned_reasons = tuple(
                    r for r in task.blocking_reasons if r is not BlockingReason.MANUAL_ACTION
                )
                async with self._db.write_tx() as tx:
                    await self._tasks_repo.update_task_status(
                        tx,
                        task.id,
                        expected_version=task.version,
                        status=task.status,
                        blocking_reasons=cleaned_reasons,
                        clear_stale=True,
                        clear_affected_attempt=True,
                        now=now,
                    )
                    await self._audit_repo.append(
                        tx,
                        actor=actor,
                        action="task.stale.continue",
                        target=task.id,
                        reason=reason,
                    )
            self._scheduler_service.request_schedule()
            return await self._task_lifecycle.get_task_response(task.id)

        # action == "restart": interrupt/settle active attempt without deleting old evidence.
        active_att = await self._tasks_repo.get_active_attempt_for_task(task.id)
        if active_att is not None:
            with contextlib.suppress(TurnNotActiveError, SetupRequiredError):
                await self._turn_controls.interrupt_attempt(
                    active_att.id, InterruptTurnRequest(reason=reason), actor=actor
                )
            async with self._turn_sync_lock, self._db.write_tx() as tx:
                latest_att = await self._tasks_repo.get_attempt(active_att.id)
                if latest_att is not None and latest_att.state in {
                    AttemptState.CREATED,
                    AttemptState.DISPATCHING,
                    AttemptState.ACTIVE,
                    AttemptState.STOP_REQUESTED,
                    AttemptState.RECONCILING,
                }:
                    cancelled_att = transition_attempt(latest_att.state, AttemptState.CANCELLED)
                    await self._tasks_repo.update_attempt_state(
                        tx,
                        latest_att.id,
                        state=cancelled_att,
                        failure_code="STALE_RESTARTED",
                        now=now,
                    )
                await self._runtime_repo.release_thread_binding(tx, active_att.id, released_at=now)
                released = await self._lease_service.release_attempt_lease(
                    tx, task_id=task.id, attempt_id=active_att.id, now=now
                )
                if released:
                    await self._budget_service.release_task_slot(
                        tx, project_id=task.project_id, run_id=task.run_id, now=now
                    )

        refreshed = await self._tasks_repo.get_task(task.id)
        if refreshed is None:
            raise NotFoundError(f"Task '{task.id}' not found")
        target_status, target_reasons = await self._compute_ready_or_pending_for_task(
            run, refreshed
        )

        async with self._db.write_tx() as tx:
            await self._workflows_repo.clear_artifact_dependencies(
                tx, consumer_task_id=refreshed.id, consumer_task_revision=refreshed.revision
            )
            await self._gates_repo.mark_gate_runs_stale(
                tx,
                run_id=run.id,
                task_id=refreshed.id,
                current_candidate_sha=None,
                reason=f"Task restarted after stale invalidation: {reason}",
            )
            cur = refreshed
            cleared_contract = cur.contract.model_copy(update={"inputs": ()})
            cur = await self._tasks_repo.update_task_status(
                tx,
                cur.id,
                expected_version=cur.version,
                status=cur.status,
                contract=cleared_contract,
                now=now,
            )
            # Step cleanly through TASK_TRANSITIONS until reaching target READY/PENDING.
            steps: tuple[TaskStatus, ...]
            if cur.status is TaskStatus.RESERVED:
                steps = (
                    TaskStatus.RECONCILING,
                    TaskStatus.RETRY_WAIT,
                    TaskStatus.STALE,
                    target_status,
                )
            elif cur.status is TaskStatus.RUNNING:
                steps = (TaskStatus.RETRY_WAIT, TaskStatus.STALE, target_status)
            elif cur.status in {
                TaskStatus.VALIDATING,
                TaskStatus.REVIEWING,
                TaskStatus.AWAITING_ACCEPTANCE,
                TaskStatus.COMPLETED,
                TaskStatus.RETRY_WAIT,
            }:
                steps = (TaskStatus.STALE, target_status)
            elif cur.status is TaskStatus.READY:
                steps = () if target_status is TaskStatus.READY else (TaskStatus.PENDING,)
            elif cur.status is TaskStatus.PENDING:
                steps = () if target_status is TaskStatus.PENDING else (TaskStatus.READY,)
            elif cur.status is TaskStatus.STALE:
                steps = (target_status,)
            else:
                raise StateConflictError(
                    f"Cannot restart task '{cur.id}' from status '{cur.status.value}'"
                )

            for step_idx, nxt in enumerate(steps):
                is_last = step_idx == len(steps) - 1
                validated = transition_task(cur.status, nxt)
                cur = await self._tasks_repo.update_task_status(
                    tx,
                    cur.id,
                    expected_version=cur.version,
                    status=validated,
                    blocking_reasons=target_reasons if is_last else cur.blocking_reasons,
                    clear_stale=is_last,
                    clear_affected_attempt=is_last,
                    clear_last_error=is_last,
                    ready_at=now if (is_last and validated is TaskStatus.READY) else None,
                    now=now,
                )
            if not steps:
                await self._tasks_repo.update_task_status(
                    tx,
                    cur.id,
                    expected_version=cur.version,
                    status=cur.status,
                    blocking_reasons=target_reasons,
                    clear_stale=True,
                    clear_affected_attempt=True,
                    clear_last_error=True,
                    now=now,
                )

            await self._audit_repo.append(
                tx,
                actor=actor,
                action="task.stale.restart",
                target=task.id,
                reason=reason,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="task.restarted",
                source="orchestrator.replan",
                scope=EventScope(project_id=run.project_id, run_id=run.id, task_id=task.id),
                payload={"taskId": task.id, "targetStatus": target_status.value, "reason": reason},
            )
        if env is not None:
            self._broker.publish_envelope(env)
        self._scheduler_service.request_schedule()
        return await self._task_lifecycle.get_task_response(task.id)

    async def propose_replan(
        self,
        run_id: str,
        *,
        trigger_type: ReplanTriggerType,
        reason: str,
        trigger_ref: str | None = None,
        instruction: str | None = None,
        user_definition: WorkflowDefinition | None = None,
        actor: str,
    ) -> ReplanProposalView:
        """Propose a bounded replan, auto-applying REORDER_ONLY when policy allows."""
        run = await self._projects_repo.get_run(run_id)
        if run is None:
            raise NotFoundError(f"Workflow run '{run_id}' not found")
        if run.definition_id is None:
            raise StateConflictError(f"Run '{run_id}' has no DAG workflow definition to replan")
        if run.status not in {
            RunStatus.RUNNING,
            RunStatus.PAUSED,
            RunStatus.PAUSING,
            RunStatus.AWAITING_ACCEPTANCE,
        }:
            raise StateConflictError(f"Cannot replan run '{run_id}' in state '{run.status.value}'")
        project = await self._projects_repo.get_project(run.project_id)
        goal = await self._projects_repo.get_goal(run.goal_id)
        if project is None or goal is None:
            raise NotFoundError(f"Project or goal missing for run '{run_id}'")

        cfg = self._config_getter()
        now = datetime.now(UTC)

        if run.replan_count >= cfg.scheduler.max_replan_proposals_per_run:
            await self._mark_run_manual_action(run, reason="replan_limit_reached", now=now)
            raise StateConflictError(
                f"Run '{run_id}' reached maxReplanProposalsPerRun "
                f"({cfg.scheduler.max_replan_proposals_per_run})"
            )
        if run.stale_stall_count >= 2:
            await self._mark_run_manual_action(run, reason="stale_stall_limit_reached", now=now)
            raise StateConflictError(
                f"Run '{run_id}' halted replanning after repeated empty/stalled replans"
            )
        if (
            run.last_replan_at is not None
            and cfg.scheduler.replan_cooldown_seconds > 0
            and (now - run.last_replan_at).total_seconds() < cfg.scheduler.replan_cooldown_seconds
        ):
            raise StateConflictError(
                f"Replan cooldown active for run '{run_id}' "
                f"({cfg.scheduler.replan_cooldown_seconds}s)"
            )

        rev_rec = await self._planner_service.generate_replan_revision(
            run=run,
            project=project,
            goal=goal,
            instruction=instruction or reason,
            user_definition=user_definition,
            actor=actor,
        )
        validation = WorkflowValidationResult.model_validate_json(rev_rec.validation_json)
        if not validation.valid:
            raise WorkflowInvalidError(
                validation.errors[0].message
                if validation.errors
                else "Replan proposal failed validation",
                details={"errors": [e.model_dump(by_alias=True) for e in validation.errors]},
            )

        cur_wf_row = await self._workflows_repo.get_definition(run.definition_id)
        if cur_wf_row is None:
            raise NotFoundError(f"Workflow definition '{run.definition_id}' not found")
        cur_def = WorkflowDefinition.model_validate_json(cur_wf_row.definition_json)
        proposed_def = WorkflowDefinition.model_validate_json(rev_rec.definition_json)
        diff = compute_plan_diff(
            cur_def,
            proposed_def,
            base_revision=run.plan_revision,
            target_revision=rev_rec.revision,
        )

        # Empty diff -> stall counter increment and stop automatic replanning.
        if (
            not diff.added_tasks
            and not diff.removed_tasks
            and not diff.modified_tasks
            and not diff.policy_changed
        ):
            latest_run = await self._projects_repo.get_run(run.id)
            if latest_run is not None:
                async with self._db.write_tx() as tx:
                    await self._projects_repo.update_run_plan_state(
                        tx,
                        latest_run.id,
                        expected_version=latest_run.version,
                        stale_stall_count=latest_run.stale_stall_count + 1,
                        last_replan_at=now,
                        now=now,
                    )
            raise StateConflictError("Replan proposal produced zero effective plan changes")

        policy = self._policy_for_run_getter(project, run)
        action_name = (
            "replan_order" if diff.change_kind is ReplanChangeKind.REORDER_ONLY else "replan_scope"
        )
        eval_res = evaluate_action(policy, action_name)
        auto_apply = eval_res.decision is PolicyDecisionKind.ALLOW

        async with self._db.write_tx() as tx:
            latest_run = await self._projects_repo.get_run(run.id)
            if latest_run is None:
                raise NotFoundError(f"Workflow run '{run.id}' not found")
            prop = await self._plans_repo.create_replan_proposal(
                tx,
                run_id=run.id,
                base_plan_revision=run.plan_revision,
                proposed_revision_id=rev_rec.id,
                trigger_type=trigger_type.value,
                trigger_ref=trigger_ref,
                reason=reason,
                change_kind=diff.change_kind.value,
                requires_approval=not auto_apply,
                status=(
                    ReplanProposalStatus.AUTO_APPLIED.value
                    if auto_apply
                    else ReplanProposalStatus.PENDING.value
                ),
                diff_json=diff.model_dump_json(by_alias=True),
                now=now,
            )
            await self._projects_repo.update_run_plan_state(
                tx,
                latest_run.id,
                expected_version=latest_run.version,
                replan_count=latest_run.replan_count + 1,
                last_replan_at=now,
                stale_stall_count=0,
                now=now,
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="replan.auto_applied" if auto_apply else "replan.proposed",
                target=prop.id,
                reason=reason,
            )

        if auto_apply:
            await self._apply_reconciled_definition(
                run_id=run.id,
                proposed_rev_id=rev_rec.id,
                diff=diff,
                proposal_id=prop.id,
                actor="system:policy",
                reason=reason,
                mark_proposal_approved=False,
            )
            refreshed = await self._plans_repo.get_replan_proposal(prop.id)
            assert refreshed is not None
            return to_replan_proposal_view(refreshed)

        async with self._db.write_tx() as tx:
            env = await self._broker.emit_in_tx(
                tx,
                event_type="replan.proposed",
                source="orchestrator.replan",
                scope=EventScope(project_id=project.id, run_id=run.id),
                payload={
                    "proposalId": prop.id,
                    "triggerType": trigger_type.value,
                    "changeKind": diff.change_kind.value,
                    "requiresApproval": True,
                },
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return to_replan_proposal_view(prop)

    async def approve_replan(
        self,
        run_id: str,
        proposal_id: str,
        *,
        reason: str = "",
        actor: str,
    ) -> RunDetailResponse:
        """Approve a pending replan proposal and reconcile the active DAG in-place."""
        proposal = await self._plans_repo.get_replan_proposal(proposal_id)
        if proposal is None or proposal.run_id != run_id:
            raise NotFoundError(f"Replan proposal '{proposal_id}' not found for run '{run_id}'")
        if proposal.status != ReplanProposalStatus.PENDING.value:
            raise StateConflictError(
                f"Replan proposal '{proposal_id}' is '{proposal.status}', not PENDING"
            )
        if proposal.proposed_revision_id is None:
            raise StateConflictError(f"Replan proposal '{proposal_id}' has no proposed revision")

        diff: PlanDiffResult | None = None
        if proposal.diff_json.strip() and proposal.diff_json.strip() != "{}":
            diff = PlanDiffResult.model_validate_json(proposal.diff_json)

        await self._apply_reconciled_definition(
            run_id=run_id,
            proposed_rev_id=proposal.proposed_revision_id,
            diff=diff,
            proposal_id=proposal.id,
            actor=actor,
            reason=reason or proposal.reason,
            mark_proposal_approved=True,
        )
        return await self._get_run_detail_cb(run_id)

    async def reject_replan(
        self,
        run_id: str,
        proposal_id: str,
        *,
        reason: str,
        actor: str,
    ) -> ReplanProposalView:
        """Reject a pending replan proposal with audit and event emission."""
        proposal = await self._plans_repo.get_replan_proposal(proposal_id)
        if proposal is None or proposal.run_id != run_id:
            raise NotFoundError(f"Replan proposal '{proposal_id}' not found for run '{run_id}'")
        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            updated = await self._plans_repo.update_replan_proposal_status(
                tx,
                proposal.id,
                status=ReplanProposalStatus.REJECTED.value,
                decided_by=actor,
                decision_reason=reason,
                now=now,
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="replan.rejected",
                target=proposal.id,
                reason=reason,
            )
            run = await self._projects_repo.get_run(run_id)
            env = await self._broker.emit_in_tx(
                tx,
                event_type="replan.rejected",
                source="orchestrator.replan",
                scope=EventScope(
                    project_id=run.project_id if run else None,
                    run_id=run_id,
                ),
                payload={"proposalId": proposal.id, "reason": reason},
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return to_replan_proposal_view(updated)

    async def _mark_run_manual_action(
        self,
        run: WorkflowRunRecord,
        *,
        reason: str,
        now: datetime,
    ) -> None:
        """Add BlockingReason.MANUAL_ACTION to run when replan limits/stall are hit."""
        if BlockingReason.MANUAL_ACTION in run.blocking_reasons:
            return
        async with self._db.write_tx() as tx:
            await self._projects_repo.update_run_status(
                tx,
                run.id,
                expected_version=run.version,
                status=run.status,
                blocking_reasons=(*run.blocking_reasons, BlockingReason.MANUAL_ACTION),
                now=now,
            )
            await self._audit_repo.append(
                tx,
                actor="system:replan",
                action="run.manual_action_required",
                target=run.id,
                reason=reason,
            )

    async def _apply_reconciled_definition(
        self,
        *,
        run_id: str,
        proposed_rev_id: str,
        diff: PlanDiffResult | None,
        proposal_id: str,
        actor: str,
        reason: str,
        mark_proposal_approved: bool,
    ) -> None:
        """Reconcile tasks, dependencies, and ledgers in-place preserving FKs and manual deps."""
        run = await self._projects_repo.get_run(run_id)
        if run is None:
            raise NotFoundError(f"Workflow run '{run_id}' not found")
        rev_rec = await self._plans_repo.get_revision_by_id(proposed_rev_id)
        if rev_rec is None:
            raise NotFoundError(f"Plan revision '{proposed_rev_id}' not found")
        definition = WorkflowDefinition.model_validate_json(rev_rec.definition_json)

        existing_tasks = await self._tasks_repo.list_tasks(run_id=run.id)
        existing_by_key = {t.logical_key: t for t in existing_tasks}
        new_keys = {t.logical_key for t in definition.tasks}
        removed_tasks = [t for t in existing_tasks if t.logical_key not in new_keys]

        # Interrupt active attempts on removed tasks under turn_sync_lock before tx settlement.
        for rem in removed_tasks:
            async with self._turn_sync_lock:
                att = await self._tasks_repo.get_active_attempt_for_task(rem.id)
                if att is not None:
                    with contextlib.suppress(TurnNotActiveError, SetupRequiredError):
                        await self._turn_controls.interrupt_attempt(
                            att.id,
                            InterruptTurnRequest(reason=f"Removed by replan: {reason}"),
                            actor=actor,
                        )

        key_to_task_id: dict[str, str] = {}
        for tmpl in definition.tasks:
            existing = existing_by_key.get(tmpl.logical_key)
            key_to_task_id[tmpl.logical_key] = (
                existing.id if existing is not None else new_ulid("task")
            )

        changes_by_key = {c.logical_key: c for c in diff.task_changes} if diff is not None else {}
        now = datetime.now(UTC)
        latest_wf = await self._workflows_repo.get_latest_definition(
            run.project_id, definition.name
        )
        wf_ver = (latest_wf.version + 1) if latest_wf is not None else definition.version
        wf_hash = compute_workflow_hash(definition)

        merged_overrides = dict(run.policy_overrides)
        merged_overrides.update(
            {
                "maxActiveTasks": definition.policy.max_active_tasks,
                "integrationStrategy": definition.policy.integration_strategy.value,
                "allowScopeOverlapOverride": definition.policy.allow_scope_overlap_override,
                "softTokenLimit": definition.policy.soft_token_limit,
                "interruptOnBudgetExceeded": definition.policy.interrupt_on_budget_exceeded,
                "failureMode": definition.policy.failure_mode,
            }
        )
        # Preserve read-only lock and strictest approval profile across replan (CHAL-P3-02).
        approval_layers = [
            PolicyLayer(
                layer_name="run",
                approval_profile=run.approval_profile,
                allow_write=bool(run.policy_overrides.get("allowWrite", True)),
            )
        ]
        if definition.policy.approval_profile is not None:
            approval_layers.append(
                PolicyLayer(
                    layer_name="workflow",
                    approval_profile=definition.policy.approval_profile,
                )
            )
        effective_approval = intersect_policy_layers(approval_layers)
        if definition.policy.approval_profile is not None:
            merged_overrides["approvalProfile"] = effective_approval.approval_profile.value
        if not effective_approval.allow_write:
            merged_overrides["allowWrite"] = False

        modified_or_removed_upstream_ids: list[str] = []

        async with self._turn_sync_lock, self._db.write_tx() as tx:
            if mark_proposal_approved:
                await self._plans_repo.update_replan_proposal_status(
                    tx,
                    proposal_id,
                    status=ReplanProposalStatus.APPROVED.value,
                    decided_by=actor,
                    decision_reason=reason,
                    now=now,
                )
            if rev_rec.approved_at is None:
                await self._plans_repo.mark_revision_approved(
                    tx,
                    rev_rec.id,
                    expected_hash=rev_rec.plan_hash,
                    actor=actor,
                    now=now,
                )
            def_row = await self._workflows_repo.create_definition(
                tx,
                project_id=run.project_id,
                name=definition.name,
                version=wf_ver,
                definition_json=definition.model_dump_json(by_alias=True),
                definition_hash=wf_hash,
                created_by=actor,
                now=now,
            )

            latest_run = await self._projects_repo.get_run(run.id)
            assert latest_run is not None
            next_run_status = (
                transition_run(latest_run.status, RunStatus.RUNNING)
                if latest_run.status is RunStatus.AWAITING_ACCEPTANCE
                else latest_run.status
            )
            next_blocking = (
                (BlockingReason.PAUSED,)
                if next_run_status in {RunStatus.PAUSED, RunStatus.PAUSING}
                else ()
            )
            await self._projects_repo.update_run_plan_state(
                tx,
                latest_run.id,
                expected_version=latest_run.version,
                definition_id=def_row.id,
                definition_version=def_row.version,
                plan_revision=rev_rec.revision,
                current_plan_hash=rev_rec.plan_hash,
                policy_overrides=merged_overrides,
                status=next_run_status,
                blocking_reasons=next_blocking,
                now=now,
            )

            dep_inputs: list[TaskDependencyInput] = []
            seen_profiles: set[str] = set()
            added_task_records: list[TaskRecord] = []

            for tmpl in definition.tasks:
                if tmpl.agent_profile_id not in seen_profiles:
                    seen_profiles.add(tmpl.agent_profile_id)
                    await self._tasks_repo.ensure_profile(
                        tx,
                        profile_id=tmpl.agent_profile_id,
                        name=tmpl.agent_profile_id.split("@", 1)[0],
                        version=1,
                        role="worker",
                        instructions="Follow task contract and stay within allowed writePaths.",
                        now=now,
                    )
                tid = key_to_task_id[tmpl.logical_key]
                translated_deps = tuple(
                    TaskDependency(
                        task_id=key_to_task_id[d.task_id],
                        condition=d.condition,
                        artifact_type=d.artifact_type,
                        optional=d.optional,
                        fallback_ref=d.fallback_ref,
                    )
                    for d in tmpl.depends_on
                )
                for d in tmpl.depends_on:
                    dep_inputs.append(
                        TaskDependencyInput(
                            task_id=tid,
                            predecessor_id=key_to_task_id[d.task_id],
                            condition=d.condition,
                            required_artifact_type=d.artifact_type,
                            optional=d.optional,
                            fallback_ref=d.fallback_ref,
                        )
                    )

                existing = existing_by_key.get(tmpl.logical_key)
                if existing is None:
                    init_status = TaskStatus.READY if not translated_deps else TaskStatus.PENDING
                    init_reasons = () if not translated_deps else (BlockingReason.DEPENDENCY,)
                    contract = TaskContract(
                        id=tid,
                        workflow_run_id=run.id,
                        revision=1,
                        title=tmpl.title,
                        type=tmpl.type,
                        objective=tmpl.objective,
                        agent_profile_id=tmpl.agent_profile_id,
                        depends_on=translated_deps,
                        scope=tmpl.scope,
                        acceptance_criteria=tmpl.acceptance_criteria,
                        expected_artifacts=tmpl.expected_artifacts,
                        gates=tmpl.gates,
                        priority=tmpl.priority,
                        budget=tmpl.budget,
                        native_delegation=tmpl.native_delegation,
                        status=init_status,
                    )
                    rec = await self._tasks_repo.create_task(
                        tx,
                        project_id=run.project_id,
                        contract=contract,
                        logical_key=tmpl.logical_key,
                        blocking_reasons=init_reasons,
                        ready_at=now if init_status is TaskStatus.READY else None,
                        now=now,
                    )
                    added_task_records.append(rec)
                    continue

                # Existing task matched by logical_key: preserve task.id and reconcile in-place.
                change = changes_by_key.get(tmpl.logical_key)
                deps_changed = bool(
                    change is not None
                    and (change.added_dependencies or change.removed_dependencies)
                ) or (existing.contract.depends_on != translated_deps)
                semantic_changed = bool(
                    change is not None
                    and (
                        change.scope_changed
                        or change.gates_changed
                        or change.objective_changed
                        or deps_changed
                    )
                )
                updated_contract = existing.contract.model_copy(
                    update={
                        "revision": existing.contract.revision + 1,
                        "title": tmpl.title,
                        "type": tmpl.type,
                        "objective": tmpl.objective,
                        "agent_profile_id": tmpl.agent_profile_id,
                        "depends_on": translated_deps,
                        "scope": tmpl.scope,
                        "acceptance_criteria": tmpl.acceptance_criteria,
                        "expected_artifacts": tmpl.expected_artifacts,
                        "gates": tmpl.gates,
                        "priority": tmpl.priority,
                        "budget": tmpl.budget,
                        "native_delegation": tmpl.native_delegation,
                    }
                )
                next_status = existing.status
                next_reasons = existing.blocking_reasons
                stale_reason_val: str | None = None
                affected_att_val: str | None = None

                if semantic_changed:
                    if existing.status in {
                        TaskStatus.VALIDATING,
                        TaskStatus.REVIEWING,
                        TaskStatus.AWAITING_ACCEPTANCE,
                        TaskStatus.COMPLETED,
                        TaskStatus.RETRY_WAIT,
                    }:
                        next_status = transition_task(existing.status, TaskStatus.STALE)
                        next_reasons = (BlockingReason.DEPENDENCY, BlockingReason.MANUAL_ACTION)
                        stale_reason_val = "replan_scope_or_gates_changed"
                        modified_or_removed_upstream_ids.append(existing.id)
                    elif existing.status is TaskStatus.READY and translated_deps:
                        next_status = transition_task(existing.status, TaskStatus.PENDING)
                        next_reasons = (BlockingReason.DEPENDENCY,)
                    elif existing.status in {
                        TaskStatus.RESERVED,
                        TaskStatus.RUNNING,
                        TaskStatus.RECONCILING,
                    }:
                        active_att = await self._tasks_repo.get_active_attempt_for_task(existing.id)
                        affected_att_val = active_att.id if active_att is not None else None
                        stale_reason_val = "replan_scope_or_gates_changed"
                        if BlockingReason.MANUAL_ACTION not in next_reasons:
                            next_reasons = (*next_reasons, BlockingReason.MANUAL_ACTION)
                        modified_or_removed_upstream_ids.append(existing.id)

                await self._tasks_repo.update_task_status(
                    tx,
                    existing.id,
                    expected_version=existing.version,
                    status=next_status,
                    blocking_reasons=next_reasons,
                    contract=updated_contract,
                    profile_id=tmpl.agent_profile_id,
                    stale_reason=stale_reason_val,
                    affected_attempt_id=affected_att_val,
                    now=now,
                )

            # Removed tasks: never DELETE rows referenced by FKs; transition to SKIPPED/CANCELLED.
            for rem in removed_tasks:
                cur_rem = await self._tasks_repo.get_task(rem.id)
                if cur_rem is None:
                    continue
                active_att = await self._tasks_repo.get_active_attempt_for_task(cur_rem.id)
                if (
                    cur_rem.status
                    in {
                        TaskStatus.COMPLETED,
                        TaskStatus.VALIDATING,
                        TaskStatus.REVIEWING,
                        TaskStatus.AWAITING_ACCEPTANCE,
                        TaskStatus.STALE,
                    }
                    or active_att is not None
                ):
                    modified_or_removed_upstream_ids.append(cur_rem.id)
                if active_att is not None:
                    if active_att.state in {
                        AttemptState.CREATED,
                        AttemptState.DISPATCHING,
                        AttemptState.ACTIVE,
                        AttemptState.STOP_REQUESTED,
                        AttemptState.RECONCILING,
                    }:
                        cancelled_att = transition_attempt(active_att.state, AttemptState.CANCELLED)
                        await self._tasks_repo.update_attempt_state(
                            tx,
                            active_att.id,
                            state=cancelled_att,
                            failure_code="REPLAN_REMOVED",
                            now=now,
                        )
                    await self._runtime_repo.release_thread_binding(
                        tx, active_att.id, released_at=now
                    )
                    released = await self._lease_service.release_attempt_lease(
                        tx, task_id=cur_rem.id, attempt_id=active_att.id, now=now
                    )
                    if released:
                        await self._budget_service.release_task_slot(
                            tx, project_id=cur_rem.project_id, run_id=run.id, now=now
                        )

                if cur_rem.status is TaskStatus.PENDING:
                    skipped = transition_task(cur_rem.status, TaskStatus.SKIPPED)
                    await self._tasks_repo.update_task_status(
                        tx,
                        cur_rem.id,
                        expected_version=cur_rem.version,
                        status=skipped,
                        blocking_reasons=(),
                        now=now,
                    )
                elif cur_rem.status not in {
                    TaskStatus.COMPLETED,
                    TaskStatus.SKIPPED,
                    TaskStatus.CANCELLED,
                    TaskStatus.FAILED,
                }:
                    cancelling = (
                        cur_rem
                        if cur_rem.status is TaskStatus.CANCELLING
                        else await self._tasks_repo.update_task_status(
                            tx,
                            cur_rem.id,
                            expected_version=cur_rem.version,
                            status=transition_task(cur_rem.status, TaskStatus.CANCELLING),
                            now=now,
                        )
                    )
                    cancelled = transition_task(cancelling.status, TaskStatus.CANCELLED)
                    await self._tasks_repo.update_task_status(
                        tx,
                        cancelling.id,
                        expected_version=cancelling.version,
                        status=cancelled,
                        blocking_reasons=(),
                        now=now,
                    )

            await self._workflows_repo.reconcile_task_dependencies(
                tx, run_id=run.id, dependencies=dep_inputs, now=now
            )
            if added_task_records:
                await self._budget_service.initialize_run_ledgers(
                    tx,
                    project_id=run.project_id,
                    run_id=run.id,
                    soft_token_limit=definition.policy.soft_token_limit,
                    max_active_tasks=definition.policy.max_active_tasks,
                    tasks=added_task_records,
                    now=now,
                )
            else:
                # Ensure run-level ledgers reflect any updated policy limits.
                await self._budget_service.initialize_run_ledgers(
                    tx,
                    project_id=run.project_id,
                    run_id=run.id,
                    soft_token_limit=definition.policy.soft_token_limit,
                    max_active_tasks=definition.policy.max_active_tasks,
                    tasks=(),
                    now=now,
                )

            await self._audit_repo.append(
                tx,
                actor=actor,
                action="replan.approved" if mark_proposal_approved else "replan.applied",
                target=proposal_id,
                reason=reason,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="replan.approved" if mark_proposal_approved else "replan.applied",
                source="orchestrator.replan",
                scope=EventScope(project_id=run.project_id, run_id=run.id),
                payload={
                    "proposalId": proposal_id,
                    "planRevision": rev_rec.revision,
                    "planHash": rev_rec.plan_hash,
                    "definitionId": def_row.id,
                },
            )
        if env is not None:
            self._broker.publish_envelope(env)
        if modified_or_removed_upstream_ids:
            await self.invalidate_downstream(
                run.id,
                changed_task_ids=tuple(dict.fromkeys(modified_or_removed_upstream_ids)),
                reason="replan_upstream_modified",
                actor=actor,
            )
        self._scheduler_service.request_schedule()
