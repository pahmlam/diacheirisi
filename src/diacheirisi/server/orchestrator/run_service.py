"""Workflow definition validation, persistence, DAG run instantiation, and run controls."""

from __future__ import annotations

import contextlib
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import assert_never

from diacheirisi.core.dag import BUILT_IN_GATE_NAMES, validate_workflow_definition
from diacheirisi.core.policy import PolicyLayer, intersect_policy_layers
from diacheirisi.core.state_machines import transition_attempt, transition_run, transition_task
from diacheirisi.core.workflow_io import import_workflow_text
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.project_repo import resolve_commit_sha
from diacheirisi.schemas.api import (
    CreateRunRequest,
    CreateWorkflowRequest,
    RunActionRequest,
    RunDetailResponse,
    RunSummary,
    TaskResponse,
    ValidateWorkflowRequest,
    WorkflowValidationResponse,
)
from diacheirisi.schemas.domain import TaskContract, TaskDependency
from diacheirisi.schemas.enums import (
    ApprovalState,
    AttemptState,
    BlockingReason,
    BudgetDimension,
    BudgetScopeType,
    IntegrationSnapshotState,
    RunStatus,
    Severity,
    TaskStatus,
)
from diacheirisi.schemas.errors import (
    DiacheirisiError,
    NotFoundError,
    StaleVersionError,
    WorkflowInvalidError,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.schemas.workflow import (
    WorkflowDefinition,
    WorkflowDefinitionRecord,
)
from diacheirisi.server.orchestrator._run_views import (
    assemble_run_summary_and_detail,
    is_dependency_satisfied,
    to_workflow_definition_schema,
)
from diacheirisi.server.orchestrator.budget_service import BudgetService
from diacheirisi.server.orchestrator.lease_service import LeaseService
from diacheirisi.server.orchestrator.scheduler_service import SchedulerService
from diacheirisi.server.orchestrator.snapshot_service import (
    collect_code_upstream_tasks,
    compute_upstream_inputs_for_tasks,
)
from diacheirisi.server.orchestrator.task_service import TaskLifecycleService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.gates import GateRepository
from diacheirisi.store.repos.integration import IntegrationRepository
from diacheirisi.store.repos.leases import LeaseRepository
from diacheirisi.store.repos.messages import MessageRepository
from diacheirisi.store.repos.plans import PlanRepository
from diacheirisi.store.repos.projects import Project, ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.settings import SettingsRepository
from diacheirisi.store.repos.snapshots import SnapshotRepository
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository
from diacheirisi.store.repos.usage import UsageRepository
from diacheirisi.store.repos.workflows import TaskDependencyInput, WorkflowRepository


class RunService:
    """Manages versioned workflow definitions, DAG runs, and run lifecycle actions."""

    def __init__(
        self,
        *,
        db: Database,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        workflows_repo: WorkflowRepository,
        leases_repo: LeaseRepository,
        gates_repo: GateRepository,
        integration_repo: IntegrationRepository,
        approvals_repo: ApprovalRepository,
        runtime_repo: RuntimeRepository,
        usage_repo: UsageRepository,
        settings_repo: SettingsRepository,
        audit_repo: AuditRepository,
        broker: EventBroker,
        git: GitCli,
        budget_service: BudgetService,
        lease_service: LeaseService,
        scheduler_service: SchedulerService,
        task_lifecycle: TaskLifecycleService,
        interrupt_attempt_cb: Callable[[str, str], Awaitable[object]],
        auth_required_getter: Callable[[], bool],
        admission_halted_getter: Callable[[], str | None],
        quota_exhausted_getter: Callable[[], bool] | None = None,
        alert_auto_pause_getter: Callable[[str | None], bool] | None = None,
    ) -> None:
        """Initialize run service with repositories, scheduler, budget, and interrupt hooks."""
        self._db = db
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._workflows_repo = workflows_repo
        self._leases_repo = leases_repo
        self._gates_repo = gates_repo
        self._integration_repo = integration_repo
        self._approvals_repo = approvals_repo
        self._runtime_repo = runtime_repo
        self._usage_repo = usage_repo
        self._settings_repo = settings_repo
        self._audit_repo = audit_repo
        self._broker = broker
        self._git = git
        self._budget_service = budget_service
        self._lease_service = lease_service
        self._scheduler_service = scheduler_service
        self._task_lifecycle = task_lifecycle
        self._interrupt_attempt_cb = interrupt_attempt_cb
        self._auth_required_getter = auth_required_getter
        self._admission_halted_getter = admission_halted_getter
        self._quota_exhausted_getter = quota_exhausted_getter
        self._alert_auto_pause_getter = alert_auto_pause_getter
        self._snapshots_repo: SnapshotRepository | None = None
        self._plans_repo: PlanRepository | None = None
        self._messages_repo: MessageRepository | None = None

    def bind_p3_services(
        self,
        *,
        snapshots_repo: SnapshotRepository,
        plans_repo: PlanRepository,
        messages_repo: MessageRepository,
    ) -> None:
        """Bind Phase 3 snapshot, plan, and message repositories for detail assembly."""
        self._snapshots_repo = snapshots_repo
        self._plans_repo = plans_repo
        self._messages_repo = messages_repo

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

    async def _known_gates(self, project_id: str | None) -> set[str]:
        """Collect built-in gate types plus project-registered gate definition names."""
        known = set(BUILT_IN_GATE_NAMES)
        if project_id is not None:
            for gdef in await self._gates_repo.list_gate_definitions(project_id):
                known.add(gdef.name)
        return known

    def _parse_definition(
        self,
        *,
        definition: WorkflowDefinition | None,
        raw_text: str | None,
        fmt: str | None,
    ) -> WorkflowDefinition:
        """Extract or safely parse a WorkflowDefinition from structured or raw payload."""
        if definition is not None:
            return definition
        if raw_text is None:
            raise WorkflowInvalidError("Workflow definition or rawText is required")
        fmt_lit = "json" if fmt == "json" else "yaml"
        return import_workflow_text(raw_text, fmt=fmt_lit)

    async def validate_workflow(
        self,
        req: ValidateWorkflowRequest,
        *,
        project_id: str | None = None,
    ) -> WorkflowValidationResponse:
        """Validate a DAG workflow without DB or Git side effects (AC-06)."""
        try:
            definition = self._parse_definition(
                definition=req.definition, raw_text=req.raw_text, fmt=req.format
            )
        except WorkflowInvalidError as exc:
            from diacheirisi.schemas.workflow import WorkflowValidationIssue

            return WorkflowValidationResponse(
                valid=False,
                errors=(
                    WorkflowValidationIssue(
                        code=exc.code,
                        severity="error",
                        path="",
                        message=exc.message,
                    ),
                ),
            )
        known_gates = await self._known_gates(project_id)
        res = validate_workflow_definition(
            definition,
            known_gates=known_gates,
            allow_code_condition=True,
        )
        return WorkflowValidationResponse(
            valid=res.valid,
            errors=res.errors,
            warnings=res.warnings,
            topo_order=res.topo_order,
            layers=res.layers,
            definition_hash=res.definition_hash,
        )

    async def create_workflow(
        self,
        req: CreateWorkflowRequest,
        *,
        actor: str,
    ) -> WorkflowDefinitionRecord:
        """Validate and persist an immutable versioned workflow definition."""
        project = await self._projects_repo.get_project(req.project_id)
        if project is None:
            raise NotFoundError(f"Project '{req.project_id}' not found")
        definition = self._parse_definition(
            definition=req.definition, raw_text=req.raw_text, fmt=req.format
        )
        known_gates = await self._known_gates(project.id)
        val = validate_workflow_definition(
            definition,
            known_gates=known_gates,
            allow_code_condition=True,
        )
        if not val.valid:
            raise WorkflowInvalidError(
                val.errors[0].message if val.errors else "Workflow validation failed",
                details={
                    "errors": [e.model_dump(by_alias=True) for e in val.errors],
                    "warnings": [w.model_dump(by_alias=True) for w in val.warnings],
                },
            )
        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            rec = await self._workflows_repo.create_definition(
                tx,
                project_id=project.id,
                name=definition.name,
                version=definition.version,
                definition_json=definition.model_dump_json(by_alias=True),
                definition_hash=val.definition_hash,
                created_by=actor,
                now=now,
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="workflow.create",
                target=rec.id,
                reason=f"Created workflow '{definition.name}' v{definition.version}",
            )
        return to_workflow_definition_schema(rec)

    async def list_workflows(
        self, *, project_id: str | None = None
    ) -> list[WorkflowDefinitionRecord]:
        """List saved workflow definitions optionally filtered by projectId."""
        rows = await self._workflows_repo.list_definitions(project_id=project_id)
        return [to_workflow_definition_schema(row) for row in rows]

    async def get_workflow(self, workflow_id: str) -> WorkflowDefinitionRecord:
        """Fetch a persisted workflow definition by ID."""
        row = await self._workflows_repo.get_definition(workflow_id)
        if row is None:
            raise NotFoundError(f"Workflow definition '{workflow_id}' not found")
        return to_workflow_definition_schema(row)

    async def create_run(
        self,
        req: CreateRunRequest,
        *,
        actor: str,
    ) -> RunDetailResponse:
        """Instantiate a DAG workflow run with frozen definition version, tasks, and ledgers."""
        project = await self._projects_repo.get_project(req.project_id)
        if project is None:
            raise NotFoundError(f"Project '{req.project_id}' not found")
        def_row = await self._workflows_repo.get_definition(req.workflow_definition_id)
        if def_row is None or def_row.project_id != project.id:
            raise NotFoundError(
                f"Workflow definition '{req.workflow_definition_id}' not found for project"
            )
        definition = WorkflowDefinition.model_validate_json(def_row.definition_json)

        base_ref = req.base_ref or project.default_base_ref
        target_ref = req.target_ref or base_ref
        if target_ref == "HEAD":
            sym = await self._git.run(
                Path(project.canonical_root),
                ("symbolic-ref", "--short", "HEAD"),
                check=False,
            )
            branch_name = sym.stdout_text.strip()
            if sym.returncode == 0 and branch_name:
                target_ref = branch_name
        base_sha = await resolve_commit_sha(self._git, Path(project.canonical_root), base_ref)

        layers = [PolicyLayer(layer_name="project", approval_profile=project.approval_profile)]
        if definition.policy.approval_profile is not None:
            layers.append(
                PolicyLayer(
                    layer_name="workflow",
                    approval_profile=definition.policy.approval_profile,
                )
            )
        if req.approval_profile is not None:
            layers.append(PolicyLayer(layer_name="run", approval_profile=req.approval_profile))
        effective_policy = intersect_policy_layers(layers)
        effective_profile = effective_policy.approval_profile

        merged_overrides: dict[str, object] = {
            "maxActiveTasks": definition.policy.max_active_tasks,
            "integrationStrategy": definition.policy.integration_strategy.value,
            "allowScopeOverlapOverride": definition.policy.allow_scope_overlap_override,
            "softTokenLimit": definition.policy.soft_token_limit,
            "interruptOnBudgetExceeded": definition.policy.interrupt_on_budget_exceeded,
            "failureMode": definition.policy.failure_mode,
        }
        merged_overrides.update(req.policy_overrides)
        if not effective_policy.allow_write:
            merged_overrides["allowWrite"] = False

        run_id = new_ulid("run")
        run_status = RunStatus.RUNNING if req.auto_start else RunStatus.DRAFT
        key_to_task_id = {t.logical_key: new_ulid("task") for t in definition.tasks}
        now = datetime.now(UTC)

        async with self._db.write_tx() as tx:
            goal = await self._projects_repo.create_goal(
                tx,
                project_id=project.id,
                user_request=req.goal_request,
                approved_by=actor,
                now=now,
            )
            run = await self._projects_repo.create_run(
                tx,
                run_id=run_id,
                project_id=project.id,
                goal_id=goal.id,
                base_sha=base_sha,
                target_ref=target_ref,
                approval_profile=effective_profile,
                status=run_status,
                definition_id=def_row.id,
                definition_version=def_row.version,
                goal_revision=goal.revision,
                policy_overrides=merged_overrides,
                now=now,
            )

            created_tasks: list[TaskRecord] = []
            dep_inputs: list[TaskDependencyInput] = []
            seen_profiles: set[str] = set()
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
                        task_id=key_to_task_id[dep.task_id],
                        condition=dep.condition,
                        artifact_type=dep.artifact_type,
                        optional=dep.optional,
                        fallback_ref=dep.fallback_ref,
                    )
                    for dep in tmpl.depends_on
                )
                for dep in tmpl.depends_on:
                    dep_inputs.append(
                        TaskDependencyInput(
                            task_id=tid,
                            predecessor_id=key_to_task_id[dep.task_id],
                            condition=dep.condition,
                            required_artifact_type=dep.artifact_type,
                            optional=dep.optional,
                            fallback_ref=dep.fallback_ref,
                        )
                    )
                initial_status = TaskStatus.READY if not translated_deps else TaskStatus.PENDING
                initial_reasons = () if not translated_deps else (BlockingReason.DEPENDENCY,)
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
                    status=initial_status,
                )
                created_tasks.append(
                    await self._tasks_repo.create_task(
                        tx,
                        project_id=project.id,
                        contract=contract,
                        logical_key=tmpl.logical_key,
                        blocking_reasons=initial_reasons,
                        ready_at=now if initial_status is TaskStatus.READY else None,
                        now=now,
                    )
                )

            if dep_inputs:
                await self._workflows_repo.create_task_dependencies(
                    tx, run_id=run.id, dependencies=dep_inputs, now=now
                )

            await self._budget_service.initialize_run_ledgers(
                tx,
                project_id=project.id,
                run_id=run.id,
                soft_token_limit=definition.policy.soft_token_limit,
                max_active_tasks=definition.policy.max_active_tasks,
                tasks=created_tasks,
                now=now,
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="run.create",
                target=run.id,
                reason=f"Instantiated workflow '{def_row.name}' v{def_row.version}",
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="run.created",
                source="orchestrator.run",
                scope=EventScope(project_id=project.id, run_id=run.id),
                payload={
                    "runId": run.id,
                    "definitionId": def_row.id,
                    "definitionVersion": def_row.version,
                    "status": run.status.value,
                },
            )
        if env is not None:
            self._broker.publish_envelope(env)
        if req.auto_start:
            self._scheduler_service.request_schedule()
        return await self.get_run_detail(run.id)

    async def get_run_detail(self, run_id: str) -> RunDetailResponse:
        """Build full RunDetailResponse for a workflow run."""
        run = await self._projects_repo.get_run(run_id)
        if run is None:
            raise NotFoundError(f"Workflow run '{run_id}' not found")
        goal = await self._projects_repo.get_goal(run.goal_id)
        estop = await self._settings_repo.get_emergency_stop()
        ledgers = await self._budget_service.get_run_ledgers(
            project_id=run.project_id,
            run_id=run.id,
        )
        tasks = await self._tasks_repo.list_tasks(run_id=run.id)
        task_tokens: dict[str, int] = {}
        task_budget_blocked: set[str] = set()
        for t in tasks:
            t_ledgers = await self._budget_service.get_ledgers_for_task(
                project_id=run.project_id,
                run_id=run.id,
                task_id=t.id,
            )
            tok_rec = next(
                (
                    b
                    for b in t_ledgers
                    if b.scope_type == BudgetScopeType.TASK.value
                    and b.scope_id == t.id
                    and b.dimension == BudgetDimension.TOKENS.value
                ),
                None,
            )
            if tok_rec is not None:
                task_tokens[t.id] = tok_rec.consumed
            if t.status is TaskStatus.READY and run.definition_id is not None:
                adm = await self._budget_service.check_admission_budget(
                    project_id=run.project_id,
                    run_id=run.id,
                    task_id=t.id,
                    exclude_slots=True,
                )
                if not adm.allowed:
                    task_budget_blocked.add(t.id)
        return await assemble_run_summary_and_detail(
            run=run,
            goal=goal,
            projects_repo=self._projects_repo,
            tasks_repo=self._tasks_repo,
            workflows_repo=self._workflows_repo,
            leases_repo=self._leases_repo,
            gates_repo=self._gates_repo,
            integration_repo=self._integration_repo,
            approvals_repo=self._approvals_repo,
            runtime_repo=self._runtime_repo,
            usage_repo=self._usage_repo,
            budget_ledgers=ledgers,
            emergency_stop_active=estop.active,
            auth_required=self._auth_required_getter(),
            runtime_degraded=self._admission_halted_getter() is not None,
            quota_exhausted=(
                self._quota_exhausted_getter()
                if self._quota_exhausted_getter is not None
                else False
            ),
            alert_auto_paused=(
                self._alert_auto_pause_getter(run.id)
                if self._alert_auto_pause_getter is not None
                else False
            ),
            task_tokens=task_tokens,
            task_budget_blocked=task_budget_blocked,
            snapshots_repo=self._snapshots_repo,
            plans_repo=self._plans_repo,
            messages_repo=self._messages_repo,
            tasks=tasks,
        )

    async def list_runs(
        self,
        *,
        project_id: str | None = None,
        status: RunStatus | None = None,
    ) -> list[RunSummary]:
        """List workflow runs with summary counts and blocking reasons without N+1 queries."""
        runs = await self._projects_repo.list_runs(project_id=project_id, status=status)
        if not runs:
            return []
        estop = await self._settings_repo.get_emergency_stop()
        pending_count = len(await self._approvals_repo.list_approvals(state=ApprovalState.PENDING))
        projects_by_id: dict[str, Project | None] = {}
        auth_required = self._auth_required_getter()
        runtime_degraded = self._admission_halted_getter() is not None
        quota_exhausted = (
            self._quota_exhausted_getter() if self._quota_exhausted_getter is not None else False
        )
        summaries: list[RunSummary] = []
        for run in runs:
            if run.project_id not in projects_by_id:
                projects_by_id[run.project_id] = await self._projects_repo.get_project(
                    run.project_id
                )
            goal = await self._projects_repo.get_goal(run.goal_id)
            ledgers = await self._budget_service.get_run_ledgers(
                project_id=run.project_id,
                run_id=run.id,
            )
            tasks = await self._tasks_repo.list_tasks(run_id=run.id)
            task_budget_blocked: set[str] = set()
            if run.definition_id is not None:
                for t in tasks:
                    if t.status is TaskStatus.READY:
                        adm = await self._budget_service.check_admission_budget(
                            project_id=run.project_id,
                            run_id=run.id,
                            task_id=t.id,
                            exclude_slots=True,
                        )
                        if not adm.allowed:
                            task_budget_blocked.add(t.id)
            detail = await assemble_run_summary_and_detail(
                run=run,
                goal=goal,
                projects_repo=self._projects_repo,
                tasks_repo=self._tasks_repo,
                workflows_repo=self._workflows_repo,
                leases_repo=self._leases_repo,
                gates_repo=self._gates_repo,
                integration_repo=self._integration_repo,
                approvals_repo=self._approvals_repo,
                runtime_repo=self._runtime_repo,
                usage_repo=self._usage_repo,
                budget_ledgers=ledgers,
                emergency_stop_active=estop.active,
                auth_required=auth_required,
                runtime_degraded=runtime_degraded,
                quota_exhausted=quota_exhausted,
                alert_auto_paused=(
                    self._alert_auto_pause_getter(run.id)
                    if self._alert_auto_pause_getter is not None
                    else False
                ),
                task_budget_blocked=task_budget_blocked,
                snapshots_repo=self._snapshots_repo,
                project=projects_by_id[run.project_id],
                tasks=tasks,
                pending_approval_count=pending_count,
                summary_only=True,
            )
            summaries.append(detail.run)
        return summaries

    async def run_action(
        self,
        run_id: str,
        req: RunActionRequest,
        *,
        expected_version: int,
        actor: str,
    ) -> RunDetailResponse:
        """Execute a run lifecycle action (start, pause, resume, cancel) with If-Match."""
        run = await self._projects_repo.get_run(run_id)
        if run is None:
            raise NotFoundError(f"Workflow run '{run_id}' not found")
        if run.version != expected_version:
            raise StaleVersionError(
                f"Workflow run '{run_id}' version mismatch",
                details={"currentVersion": run.version},
            )
        reason = req.reason or f"Run action: {req.action}"
        match req.action:
            case "start":
                await self._start_or_resume_run(run, actor=actor, reason=reason, is_resume=False)
            case "resume":
                await self._start_or_resume_run(run, actor=actor, reason=reason, is_resume=True)
            case "pause_admission":
                await self._pause_run(run, interrupt_active=False, actor=actor, reason=reason)
            case "pause_interrupt":
                await self._pause_run(run, interrupt_active=True, actor=actor, reason=reason)
            case "cancel":
                await self._cancel_run(run, actor=actor, reason=reason)
            case _ as unreachable:
                assert_never(unreachable)
        return await self.get_run_detail(run_id)

    async def _start_or_resume_run(
        self,
        run: WorkflowRunRecord,
        *,
        actor: str,
        reason: str,
        is_resume: bool,
    ) -> None:
        """Transition DRAFT/AWAITING_PLAN_APPROVAL/PAUSED run to RUNNING and wake scheduler."""
        if not is_resume and run.status is RunStatus.DRAFT:
            next_mid = transition_run(run.status, RunStatus.AWAITING_PLAN_APPROVAL)
            target = transition_run(next_mid, RunStatus.RUNNING)
            async with self._db.write_tx() as tx:
                mid_run = await self._projects_repo.update_run_status(
                    tx, run.id, expected_version=run.version, status=next_mid
                )
                await self._projects_repo.update_run_status(
                    tx,
                    run.id,
                    expected_version=mid_run.version,
                    status=target,
                    blocking_reasons=(),
                )
                await self._audit_repo.append(
                    tx, actor=actor, action="run.start", target=run.id, reason=reason
                )
        else:
            target = transition_run(run.status, RunStatus.RUNNING)
            async with self._db.write_tx() as tx:
                await self._projects_repo.update_run_status(
                    tx,
                    run.id,
                    expected_version=run.version,
                    status=target,
                    blocking_reasons=(),
                )
                await self._audit_repo.append(
                    tx,
                    actor=actor,
                    action="run.resume" if is_resume else "run.start",
                    target=run.id,
                    reason=reason,
                )
        self._scheduler_service.request_schedule()

    async def _pause_run(
        self,
        run: WorkflowRunRecord,
        *,
        interrupt_active: bool,
        actor: str,
        reason: str,
    ) -> None:
        """Pause a RUNNING workflow run, optionally interrupting active attempts."""
        pausing = transition_run(run.status, RunStatus.PAUSING)
        async with self._db.write_tx() as tx:
            cur = await self._projects_repo.update_run_status(
                tx,
                run.id,
                expected_version=run.version,
                status=pausing,
                blocking_reasons=(BlockingReason.PAUSED,),
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="run.pause_interrupt" if interrupt_active else "run.pause_admission",
                target=run.id,
                reason=reason,
            )

        tasks = await self._tasks_repo.list_tasks(run_id=run.id)
        active_attempts: list[AttemptRecord] = []
        for task in tasks:
            att = await self._tasks_repo.get_active_attempt_for_task(task.id)
            if att is not None:
                active_attempts.append(att)

        if interrupt_active:
            for att in active_attempts:
                with contextlib.suppress(DiacheirisiError):
                    await self._interrupt_attempt_cb(att.id, reason)
        if not active_attempts:
            paused = transition_run(cur.status, RunStatus.PAUSED)
            async with self._db.write_tx() as tx:
                await self._projects_repo.update_run_status(
                    tx,
                    run.id,
                    expected_version=cur.version,
                    status=paused,
                    blocking_reasons=(BlockingReason.PAUSED,),
                )

    async def _cancel_run(
        self,
        run: WorkflowRunRecord,
        *,
        actor: str,
        reason: str,
    ) -> None:
        """Cancel a workflow run, interrupt active turns, release leases/slots, keep worktrees."""
        cancelling = transition_run(run.status, RunStatus.CANCELLING)
        async with self._db.write_tx() as tx:
            cur = await self._projects_repo.update_run_status(
                tx, run.id, expected_version=run.version, status=cancelling
            )
            await self._audit_repo.append(
                tx, actor=actor, action="run.cancel", target=run.id, reason=reason
            )

        tasks = await self._tasks_repo.list_tasks(run_id=run.id)
        for task in tasks:
            att = await self._tasks_repo.get_active_attempt_for_task(task.id)
            if att is not None:
                with contextlib.suppress(DiacheirisiError):
                    await self._interrupt_attempt_cb(att.id, reason)
                async with self._db.write_tx() as tx:
                    if att.state in {
                        AttemptState.CREATED,
                        AttemptState.DISPATCHING,
                        AttemptState.ACTIVE,
                        AttemptState.STOP_REQUESTED,
                        AttemptState.RECONCILING,
                    }:
                        cancelled_att = transition_attempt(att.state, AttemptState.CANCELLED)
                        await self._tasks_repo.update_attempt_state(
                            tx, att.id, state=cancelled_att, failure_code="RUN_CANCELLED"
                        )
                    await self._runtime_repo.release_thread_binding(tx, att.id)
                    released = await self._lease_service.release_attempt_lease(
                        tx, task_id=task.id, attempt_id=att.id
                    )
                    if released:
                        await self._budget_service.release_task_slot(
                            tx, project_id=task.project_id, run_id=run.id
                        )

            latest_task = await self._tasks_repo.get_task(task.id)
            if latest_task is not None and latest_task.status not in {
                TaskStatus.COMPLETED,
                TaskStatus.SKIPPED,
                TaskStatus.CANCELLED,
                TaskStatus.FAILED,
            }:
                async with self._db.write_tx() as tx:
                    if latest_task.status is not TaskStatus.CANCELLING:
                        mid = transition_task(latest_task.status, TaskStatus.CANCELLING)
                        latest_task = await self._tasks_repo.update_task_status(
                            tx,
                            latest_task.id,
                            expected_version=latest_task.version,
                            status=mid,
                        )
                    done_task = transition_task(latest_task.status, TaskStatus.CANCELLED)
                    await self._tasks_repo.update_task_status(
                        tx,
                        latest_task.id,
                        expected_version=latest_task.version,
                        status=done_task,
                        blocking_reasons=(),
                    )

        cancelled = transition_run(cur.status, RunStatus.CANCELLED)
        async with self._db.write_tx() as tx:
            await self._projects_repo.update_run_status(
                tx, run.id, expected_version=cur.version, status=cancelled, blocking_reasons=()
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="run.cancelled",
                source="orchestrator.run",
                scope=EventScope(project_id=run.project_id, run_id=run.id),
                payload={"runId": run.id, "reason": reason},
                severity=Severity.WARNING,
            )
        if env is not None:
            self._broker.publish_envelope(env)

    async def satisfy_manual_dependency(
        self,
        task_id: str,
        dep_id: str,
        *,
        reason: str,
        actor: str,
    ) -> TaskResponse:
        """Mark a manual dependency edge satisfied, re-evaluate readiness, and wake scheduler."""
        task = await self._tasks_repo.get_task(task_id)
        if task is None:
            raise NotFoundError(f"Task '{task_id}' not found")
        deps = await self._workflows_repo.list_task_dependencies(task.run_id, task_id=task.id)
        target_dep = next((d for d in deps if d.id == dep_id), None)
        if target_dep is None:
            raise NotFoundError(f"Dependency '{dep_id}' not found for task '{task_id}'")

        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            await self._workflows_repo.mark_manual_dependency_satisfied(
                tx, dep_id, actor=actor, now=now
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="dependency.manual_satisfied",
                target=dep_id,
                reason=reason,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="dependency.satisfied",
                source="orchestrator.run",
                scope=EventScope(project_id=task.project_id, run_id=task.run_id, task_id=task.id),
                payload={"taskId": task.id, "dependencyId": dep_id, "reason": reason},
            )
        if env is not None:
            self._broker.publish_envelope(env)

        all_tasks = {t.id: t for t in await self._tasks_repo.list_tasks(run_id=task.run_id)}
        all_run_deps = await self._workflows_repo.list_task_dependencies(task.run_id)
        refreshed_deps = [d for d in all_run_deps if d.task_id == task.id]
        ready_snap_exists = True
        run = await self._projects_repo.get_run(task.run_id)
        if run is not None and self._snapshots_repo is not None:
            has_code, upstream_tasks, all_code_ok = collect_code_upstream_tasks(
                task, all_tasks, all_run_deps
            )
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
        if task.status is TaskStatus.PENDING and all(
            is_dependency_satisfied(d, all_tasks, ready_snapshot_exists=ready_snap_exists)
            for d in refreshed_deps
        ):
            ready_status = transition_task(task.status, TaskStatus.READY)
            async with self._db.write_tx() as tx:
                await self._tasks_repo.update_task_status(
                    tx,
                    task.id,
                    expected_version=task.version,
                    status=ready_status,
                    blocking_reasons=(),
                    ready_at=now,
                    now=now,
                )
        self._scheduler_service.request_schedule()
        return await self._task_lifecycle.get_task_response(task_id)
