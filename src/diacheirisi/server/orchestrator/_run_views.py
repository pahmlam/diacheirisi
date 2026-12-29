"""View conversion and snapshot assembly helpers for workflows, runs, tasks, and budgets."""

from __future__ import annotations

from datetime import UTC, datetime

from diacheirisi.core.blocking import (
    RunBlockingFacts,
    TaskBlockingFacts,
    derive_run_blocking_reasons,
    derive_task_blocking_reasons,
)
from diacheirisi.core.path_scope import normalize_scope_pattern, scopes_overlap
from diacheirisi.schemas.api import RunDetailResponse, RunSummary, RunTaskDetail
from diacheirisi.schemas.enums import (
    ApprovalState,
    AttemptState,
    BlockingReason,
    BudgetDimension,
    BudgetScopeType,
    DependencyCondition,
    IntegrationSnapshotState,
    LeaseResourceType,
    LeaseState,
    MessageDeliveryState,
    MessageTrustLevel,
    MessageType,
    PathAccessMode,
    ReplanChangeKind,
    ReplanProposalStatus,
    ReplanTriggerType,
    RunStatus,
    TaskStatus,
    TrustStatus,
    WorkspaceMode,
)
from diacheirisi.schemas.messages import MessageView
from diacheirisi.schemas.planner import PlanDiffResult, ReplanProposalView
from diacheirisi.schemas.workflow import (
    BudgetLedgerView,
    LeaseSummary,
    TaskDependencyView,
    WorkflowDefinition,
)
from diacheirisi.schemas.workflow import (
    WorkflowDefinitionRecord as SchemaWorkflowDefinitionRecord,
)
from diacheirisi.server.orchestrator._gate_executors import to_gate_run_view
from diacheirisi.server.orchestrator.integration_service import to_candidate_view
from diacheirisi.server.orchestrator.snapshot_service import (
    collect_code_upstream_tasks,
    compute_upstream_inputs_for_tasks,
    to_snapshot_view,
)
from diacheirisi.server.orchestrator.task_service import build_attempt_response
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.budgets import BudgetLedgerRecord
from diacheirisi.store.repos.gates import GateRepository
from diacheirisi.store.repos.integration import IntegrationRepository
from diacheirisi.store.repos.leases import LeaseRecord, LeaseRepository
from diacheirisi.store.repos.messages import MessageRecord, MessageRepository
from diacheirisi.store.repos.plans import PlanRepository, ReplanProposalRecord
from diacheirisi.store.repos.projects import (
    GoalRecord,
    Project,
    ProjectRepository,
    WorkflowRunRecord,
)
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.snapshots import SnapshotRepository
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository
from diacheirisi.store.repos.usage import UsageRepository
from diacheirisi.store.repos.workflows import (
    TaskDependencyRecord,
    WorkflowDefinitionRecord,
    WorkflowRepository,
)


def to_replan_proposal_view(rec: ReplanProposalRecord) -> ReplanProposalView:
    """Convert a store ReplanProposalRecord into API ReplanProposalView."""
    diff: PlanDiffResult | None = None
    stripped_diff = rec.diff_json.strip()
    if stripped_diff and stripped_diff != "{}":
        diff = PlanDiffResult.model_validate_json(stripped_diff)
    return ReplanProposalView(
        id=rec.id,
        run_id=rec.run_id,
        base_plan_revision=rec.base_plan_revision,
        proposed_revision_id=rec.proposed_revision_id,
        trigger_type=ReplanTriggerType(rec.trigger_type),
        trigger_ref=rec.trigger_ref,
        reason=rec.reason,
        change_kind=ReplanChangeKind(rec.change_kind),
        requires_approval=rec.requires_approval,
        status=ReplanProposalStatus(rec.status),
        diff=diff,
        decided_by=rec.decided_by,
        decided_at=rec.decided_at,
        decision_reason=rec.decision_reason,
        created_at=rec.created_at,
        updated_at=rec.updated_at,
    )


def to_message_view(rec: MessageRecord) -> MessageView:
    """Convert a store MessageRecord into API MessageView."""
    return MessageView(
        id=rec.id,
        run_id=rec.run_id,
        producer_ref=rec.producer_ref,
        recipient_scope=rec.recipient_scope,
        recipient_task_id=rec.recipient_task_id,
        task_id=rec.task_id,
        attempt_id=rec.attempt_id,
        type=MessageType(rec.type),
        content=rec.content,
        artifact_refs=rec.artifact_refs,
        trust_level=MessageTrustLevel(rec.trust_level),
        sensitivity=rec.sensitivity,
        correlation_id=rec.correlation_id,
        reply_to_message_id=rec.reply_to_message_id,
        state=MessageDeliveryState(rec.state),
        delivery_attempt_id=rec.delivery_attempt_id,
        delivery_error=rec.delivery_error,
        expires_at=rec.expires_at,
        created_at=rec.created_at,
        updated_at=rec.updated_at,
    )


def to_workflow_definition_schema(
    rec: WorkflowDefinitionRecord,
) -> SchemaWorkflowDefinitionRecord:
    """Convert a store WorkflowDefinitionRecord into an API WorkflowDefinitionRecord."""
    definition = WorkflowDefinition.model_validate_json(rec.definition_json)
    return SchemaWorkflowDefinitionRecord(
        id=rec.id,
        project_id=rec.project_id,
        name=rec.name,
        version=rec.version,
        schema_version=1,
        hash=rec.hash,
        definition=definition,
        created_by=rec.created_by,
        created_at=rec.created_at,
        updated_at=rec.updated_at,
    )


def to_lease_summary(rec: LeaseRecord) -> LeaseSummary:
    """Convert a store LeaseRecord into API LeaseSummary."""
    return LeaseSummary(
        id=rec.id,
        resource_type=LeaseResourceType(rec.resource_type),
        resource_key=rec.resource_key,
        owner_id=rec.owner_id,
        generation=rec.generation,
        ttl_seconds=rec.ttl_seconds,
        expires_at=rec.expires_at,
        renewed_at=rec.renewed_at,
        state=LeaseState(rec.state),
    )


def to_budget_ledger_view(rec: BudgetLedgerRecord) -> BudgetLedgerView:
    """Convert a store BudgetLedgerRecord into API BudgetLedgerView."""
    return BudgetLedgerView(
        id=rec.id,
        scope_type=BudgetScopeType(rec.scope_type),
        scope_id=rec.scope_id,
        dimension=BudgetDimension(rec.dimension),
        limit_value=rec.limit_value,
        reserved=rec.reserved,
        consumed=rec.consumed,
        unknown_amount=rec.unknown_amount,
        warned_at=rec.warned_at,
        halted_at=rec.halted_at,
        freshness_ms=int(rec.freshness.timestamp() * 1000),
        version=rec.version,
    )


def is_dependency_satisfied(
    dep: TaskDependencyRecord,
    tasks_by_id: dict[str, TaskRecord],
    *,
    ready_snapshot_exists: bool = True,
) -> bool:
    """Compute live satisfaction boolean for a TaskDependencyRecord."""
    if dep.condition is DependencyCondition.MANUAL:
        return dep.manual_satisfied
    pred = tasks_by_id.get(dep.predecessor_id)
    if pred is None:
        return False
    if dep.condition is DependencyCondition.CODE:
        return pred.status is TaskStatus.COMPLETED and ready_snapshot_exists
    if pred.status is TaskStatus.COMPLETED:
        return True
    return dep.optional and pred.status is TaskStatus.SKIPPED


def to_task_dependency_view(
    dep: TaskDependencyRecord,
    *,
    satisfied: bool,
) -> TaskDependencyView:
    """Convert TaskDependencyRecord into API TaskDependencyView."""
    return TaskDependencyView(
        id=dep.id,
        task_id=dep.task_id,
        predecessor_id=dep.predecessor_id,
        condition=dep.condition,
        required_artifact_type=dep.required_artifact_type,
        optional=dep.optional,
        fallback_ref=dep.fallback_ref,
        satisfied=satisfied,
        manual_satisfied=dep.manual_satisfied,
        manual_satisfied_by=dep.manual_satisfied_by,
        manual_satisfied_at=dep.manual_satisfied_at,
    )


_ACTIVE_ATTEMPT_STATES = frozenset(
    {
        AttemptState.CREATED,
        AttemptState.DISPATCHING,
        AttemptState.ACTIVE,
        AttemptState.STOP_REQUESTED,
        AttemptState.RECONCILING,
    }
)


async def assemble_run_summary_and_detail(
    *,
    run: WorkflowRunRecord,
    goal: GoalRecord | None,
    projects_repo: ProjectRepository,
    tasks_repo: TaskRepository,
    workflows_repo: WorkflowRepository,
    leases_repo: LeaseRepository,
    gates_repo: GateRepository,
    integration_repo: IntegrationRepository,
    approvals_repo: ApprovalRepository,
    runtime_repo: RuntimeRepository,
    usage_repo: UsageRepository,
    budget_ledgers: list[BudgetLedgerRecord],
    emergency_stop_active: bool,
    auth_required: bool,
    runtime_degraded: bool,
    quota_exhausted: bool = False,
    alert_auto_paused: bool = False,
    task_tokens: dict[str, int] | None = None,
    task_budget_blocked: set[str] | None = None,
    snapshots_repo: SnapshotRepository | None = None,
    plans_repo: PlanRepository | None = None,
    messages_repo: MessageRepository | None = None,
    project: Project | None = None,
    tasks: list[TaskRecord] | None = None,
    pending_approval_count: int | None = None,
    active_leases_by_task: dict[str, LeaseRecord] | None = None,
    summary_only: bool = False,
) -> RunDetailResponse:
    """Build complete RunDetailResponse with batched attempts and leases (no N+1 queries)."""
    _ = usage_repo
    tokens_by_task: dict[str, int] = {} if task_tokens is None else task_tokens
    budget_blocked_ids: set[str] = set() if task_budget_blocked is None else task_budget_blocked
    resolved_project = (
        project if project is not None else await projects_repo.get_project(run.project_id)
    )
    resolved_tasks = tasks if tasks is not None else await tasks_repo.list_tasks(run_id=run.id)
    tasks_by_id = {t.id: t for t in resolved_tasks}
    deps = await workflows_repo.list_task_dependencies(run.id)
    has_any_code_dep = any(d.condition is DependencyCondition.CODE for d in deps)
    snapshots_list = (
        await snapshots_repo.list_snapshots_for_run(run.id)
        if snapshots_repo is not None and (not summary_only or has_any_code_dep)
        else []
    )
    ready_snap_hashes = {
        s.upstream_set_hash
        for s in snapshots_list
        if s.state == IntegrationSnapshotState.READY.value and s.snapshot_sha is not None
    }

    task_code_state: dict[str, tuple[bool, bool, bool]] = {}
    for task in resolved_tasks:
        has_code, upstream_tasks, all_code_ok = collect_code_upstream_tasks(task, tasks_by_id, deps)
        ready_snap_exists = False
        if has_code and all_code_ok:
            up_hash, _inputs, _map = await compute_upstream_inputs_for_tasks(
                run_base_sha=run.base_sha,
                upstream_tasks=upstream_tasks,
                tasks_repo=tasks_repo,
            )
            ready_snap_exists = up_hash in ready_snap_hashes
        task_code_state[task.id] = (has_code, all_code_ok, ready_snap_exists)

    deps_by_task: dict[str, list[TaskDependencyView]] = {}
    all_edge_views: list[TaskDependencyView] = []
    for dep in deps:
        _hc, _ac, ready_snap_exists = task_code_state.get(dep.task_id, (False, False, False))
        sat = is_dependency_satisfied(dep, tasks_by_id, ready_snapshot_exists=ready_snap_exists)
        view = to_task_dependency_view(dep, satisfied=sat)
        deps_by_task.setdefault(dep.task_id, []).append(view)
        if not summary_only:
            all_edge_views.append(view)

    if pending_approval_count is None:
        pending_approvals = await approvals_repo.list_approvals(state=ApprovalState.PENDING)
        pending_count = len(pending_approvals)
    else:
        pending_count = pending_approval_count

    run_attempts = await tasks_repo.list_attempts_for_run(run.id)
    attempts_by_task: dict[str, list[AttemptRecord]] = {}
    active_attempt_by_task: dict[str, AttemptRecord] = {}
    for att in run_attempts:
        attempts_by_task.setdefault(att.task_id, []).append(att)
        if att.state in _ACTIVE_ATTEMPT_STATES:
            active_attempt_by_task[att.task_id] = att

    if summary_only:
        lease_by_task_id: dict[str, LeaseRecord] = {}
    elif active_leases_by_task is not None:
        lease_by_task_id = active_leases_by_task
    else:
        active_leases = await leases_repo.list_active_leases(
            resource_type=LeaseResourceType.ATTEMPT.value
        )
        lease_by_task_id = {lease.resource_key: lease for lease in active_leases}

    run_gates = (
        [] if summary_only else await gates_repo.list_gate_runs(run_id=run.id, include_stale=True)
    )
    allow_overlap = bool(run.policy_overrides.get("allowScopeOverlapOverride", False))
    needs_scope_check = (
        resolved_project is not None
        and run.definition_id is not None
        and not allow_overlap
        and any(
            t.status is TaskStatus.READY
            and t.contract.scope.workspace_mode is WorkspaceMode.ISOLATED_WRITE
            for t in resolved_tasks
        )
    )
    active_reservations = (
        await leases_repo.list_active_path_reservations(resolved_project.repo_identity)
        if resolved_project is not None and needs_scope_check
        else []
    )
    has_exclusive_integ = any(
        r.access_mode == PathAccessMode.EXCLUSIVE_INTEGRATION.value for r in active_reservations
    )
    active_write_scopes = [
        r.canonical_scope
        for r in active_reservations
        if r.access_mode == PathAccessMode.WRITE.value
    ]

    untrusted = resolved_project is None or resolved_project.trust_status is not TrustStatus.TRUSTED
    task_details: list[RunTaskDetail] = []
    child_reason_sets: list[frozenset[BlockingReason]] = []

    for task in resolved_tasks:
        task_deps = deps_by_task.get(task.id, [])
        has_unmet = any(not d.satisfied for d in task_deps)
        attempts = attempts_by_task.get(task.id, [])
        active_att = active_attempt_by_task.get(task.id)
        active_att_resp = (
            await build_attempt_response(active_att, runtime_repo)
            if not summary_only and active_att is not None
            else None
        )
        lease_rec = lease_by_task_id.get(task.id) if not summary_only else None
        task_gate_views = (
            tuple(to_gate_run_view(g) for g in run_gates if g.task_id == task.id)
            if not summary_only
            else ()
        )
        transient_scope = False
        transient_manual = False
        if task.status is TaskStatus.READY and run.definition_id is not None:
            if run.status not in {RunStatus.RUNNING, RunStatus.PAUSING, RunStatus.PAUSED}:
                transient_manual = True
            if (
                task.contract.scope.workspace_mode is WorkspaceMode.ISOLATED_WRITE
                and not allow_overlap
            ):
                norm_writes = tuple(
                    normalize_scope_pattern(p) for p in task.contract.scope.write_paths
                )
                transient_scope = has_exclusive_integ or (
                    bool(active_write_scopes)
                    and bool(norm_writes)
                    and scopes_overlap(norm_writes, active_write_scopes)
                )
        has_code, all_code_ok, ready_snap_exists = task_code_state.get(
            task.id, (False, False, False)
        )
        awaiting_snapshot = (
            task.status is TaskStatus.PENDING and has_code and all_code_ok and not ready_snap_exists
        ) or (BlockingReason.SNAPSHOT_PENDING in task.blocking_reasons)
        reasons = derive_task_blocking_reasons(
            TaskBlockingFacts(
                status=task.status,
                has_unmet_dependencies=has_unmet,
                awaiting_snapshot=awaiting_snapshot,
                pending_approval_count=pending_count if active_att is not None else 0,
                auth_required=auth_required,
                scope_conflict=(
                    transient_scope or BlockingReason.SCOPE_CONFLICT in task.blocking_reasons
                ),
                integration_conflict=(
                    BlockingReason.INTEGRATION_CONFLICT in run.blocking_reasons
                    or BlockingReason.INTEGRATION_CONFLICT in task.blocking_reasons
                ),
                budget_exhausted=(
                    task.id in budget_blocked_ids or BlockingReason.BUDGET in task.blocking_reasons
                ),
                quota_exhausted=quota_exhausted,
                run_paused=(
                    run.status in {RunStatus.PAUSING, RunStatus.PAUSED} or alert_auto_paused
                ),
                emergency_stop_active=emergency_stop_active,
                requires_manual_action=(
                    untrusted
                    or transient_manual
                    or task.affected_attempt_id is not None
                    or BlockingReason.MANUAL_ACTION in task.blocking_reasons
                ),
                runtime_degraded=runtime_degraded,
            )
        )
        child_reason_sets.append(frozenset(reasons))
        if not summary_only:
            task_details.append(
                RunTaskDetail(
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
                    active_attempt_id=active_att.id if active_att is not None else None,
                    created_at=task.created_at,
                    updated_at=task.updated_at,
                    logical_key=task.logical_key,
                    priority=task.contract.priority,
                    scope=task.contract.scope,
                    budget=task.contract.budget,
                    gates=task.contract.gates,
                    depends_on=tuple(task_deps),
                    active_attempt=active_att_resp,
                    active_lease=to_lease_summary(lease_rec) if lease_rec is not None else None,
                    gate_runs=task_gate_views,
                    tokens_consumed=tokens_by_task.get(task.id, 0),
                    attempts_used=len(attempts),
                    stale_reason=task.stale_reason,
                    stale_source_ref=task.stale_source_ref,
                    affected_attempt_id=task.affected_attempt_id,
                )
            )

    run_tok_ledger = next(
        (
            b
            for b in budget_ledgers
            if b.scope_type == BudgetScopeType.RUN.value
            and b.scope_id == run.id
            and b.dimension == BudgetDimension.TOKENS.value
        ),
        None,
    )
    tokens_consumed = run_tok_ledger.consumed if run_tok_ledger is not None else 0
    soft_limit = run_tok_ledger.limit_value if run_tok_ledger is not None else None
    effective_task_reasons = (
        (*child_reason_sets, frozenset({BlockingReason.PAUSED}))
        if alert_auto_paused
        else tuple(child_reason_sets)
    )
    run_reasons = derive_run_blocking_reasons(
        RunBlockingFacts(
            status=run.status,
            task_reasons=effective_task_reasons,
            auth_required=auth_required,
            integration_conflict=BlockingReason.INTEGRATION_CONFLICT in run.blocking_reasons,
            budget_exhausted=any(
                b.halted_at is not None for b in budget_ledgers if b.scope_id == run.id
            ),
            quota_exhausted=quota_exhausted,
            emergency_stop_active=emergency_stop_active,
            requires_manual_action=(
                untrusted or BlockingReason.MANUAL_ACTION in run.blocking_reasons
            ),
            runtime_degraded=runtime_degraded,
        )
    )
    completed_count = sum(1 for t in resolved_tasks if t.status is TaskStatus.COMPLETED)
    now = datetime.now(UTC)
    age_ms = max(0, int((now - run.created_at).total_seconds() * 1000))
    cand = None if summary_only else await integration_repo.get_latest_candidate_for_run(run.id)
    replan_proposals = (
        await plans_repo.list_replan_proposals(run.id)
        if not summary_only and plans_repo is not None
        else []
    )
    run_messages = (
        await messages_repo.list_messages(run.id)
        if not summary_only and messages_repo is not None
        else []
    )

    summary = RunSummary(
        id=run.id,
        project_id=run.project_id,
        goal_id=run.goal_id,
        definition_id=run.definition_id,
        definition_version=run.definition_version,
        goal_request=goal.user_request if goal is not None else "",
        goal_revision=run.goal_revision,
        current_plan_hash=run.current_plan_hash,
        replan_count=run.replan_count,
        status=run.status,
        base_ref=run.target_ref,
        base_sha=run.base_sha,
        target_ref=run.target_ref,
        approval_profile=run.approval_profile,
        version=run.version,
        blocking_reasons=run_reasons,
        tasks_total=len(resolved_tasks),
        tasks_completed=completed_count,
        tasks_summary=f"{completed_count}/{len(resolved_tasks)}",
        tokens_consumed=tokens_consumed,
        soft_token_limit=soft_limit,
        age_ms=age_ms,
        created_at=run.created_at,
        updated_at=run.updated_at,
    )
    return RunDetailResponse(
        run=summary,
        tasks=tuple(task_details),
        edges=tuple(all_edge_views),
        budget_summary=tuple(to_budget_ledger_view(b) for b in budget_ledgers),
        candidate=to_candidate_view(cand) if cand is not None else None,
        snapshots=tuple(to_snapshot_view(s) for s in snapshots_list),
        replan_proposals=tuple(to_replan_proposal_view(p) for p in replan_proposals),
        messages=tuple(to_message_view(m) for m in run_messages),
    )
