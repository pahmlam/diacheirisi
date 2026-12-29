"""FastAPI application factory, lifespan wiring, and static SPA serving."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path

import structlog
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from diacheirisi.codex_adapter.protocol import CodingRuntimeAdapter
from diacheirisi.core.policy import EffectivePolicy, PolicyLayer, intersect_policy_layers
from diacheirisi.core.templates import BUILTIN_WORKFLOW_TEMPLATES
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.schemas.api import InterruptTurnRequest
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.domain import AgentResultContract, Project
from diacheirisi.schemas.errors import DiacheirisiError, StorageError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.auth import build_pairing_url, issue_bootstrap_token
from diacheirisi.server.context import AppContext
from diacheirisi.server.logging import configure_logging
from diacheirisi.server.middleware import SecurityMiddleware, diacheirisi_exception_handler
from diacheirisi.server.orchestrator.alert_service import AlertService
from diacheirisi.server.orchestrator.analytics_service import AnalyticsService
from diacheirisi.server.orchestrator.approval_service import ApprovalService
from diacheirisi.server.orchestrator.budget_service import BudgetService
from diacheirisi.server.orchestrator.control_service import ControlService
from diacheirisi.server.orchestrator.gate_service import GateService
from diacheirisi.server.orchestrator.handoff_service import HandoffService
from diacheirisi.server.orchestrator.integration_service import IntegrationService
from diacheirisi.server.orchestrator.lease_service import LeaseService
from diacheirisi.server.orchestrator.message_service import MessageBusService
from diacheirisi.server.orchestrator.notification_service import NotificationService
from diacheirisi.server.orchestrator.planner_service import PlannerService
from diacheirisi.server.orchestrator.recovery_service import RecoveryService
from diacheirisi.server.orchestrator.replan_service import ReplanService
from diacheirisi.server.orchestrator.reviewer_service import ReviewerService
from diacheirisi.server.orchestrator.run_service import RunService
from diacheirisi.server.orchestrator.runtime_service import (
    RuntimeService,
    compute_effective_policy_for_run_task,
)
from diacheirisi.server.orchestrator.scheduler_service import SchedulerService
from diacheirisi.server.orchestrator.snapshot_service import SnapshotService
from diacheirisi.server.orchestrator.supervisor_service import SupervisorService
from diacheirisi.server.orchestrator.usage_service import UsageService
from diacheirisi.server.routes import build_api_v1_router
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.backup import DbDiagnosticReport, diagnose_sqlite_integrity
from diacheirisi.store.database import Database
from diacheirisi.store.journal import CommandJournal, IdempotencyStore
from diacheirisi.store.migrator import apply_migrations
from diacheirisi.store.repos.alerts import AlertRepository
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.budgets import BudgetRepository
from diacheirisi.store.repos.events import EventRepository
from diacheirisi.store.repos.external_sessions import ExternalSessionRepository
from diacheirisi.store.repos.gates import GateRepository
from diacheirisi.store.repos.handoffs import HandoffRepository
from diacheirisi.store.repos.integration import IntegrationRepository
from diacheirisi.store.repos.leases import LeaseRepository
from diacheirisi.store.repos.messages import MessageRepository
from diacheirisi.store.repos.plans import PlanRepository
from diacheirisi.store.repos.projects import ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.sessions import SessionRepository
from diacheirisi.store.repos.settings import SettingsRepository
from diacheirisi.store.repos.snapshots import SnapshotRepository
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository
from diacheirisi.store.repos.templates import TemplateRepository, WorkflowTemplateRecord
from diacheirisi.store.repos.usage import UsageRepository
from diacheirisi.store.repos.workflows import WorkflowRepository
from diacheirisi.store.retention import RetentionManager

_LOG = structlog.get_logger(__name__)
_STATIC_DIR = Path(__file__).resolve().parent / "static"


def _build_context(
    config: DiacheirisiConfig,
    *,
    data_dir: Path,
    adapter: CodingRuntimeAdapter | None,
    diagnostic_readonly: bool = False,
    diagnostic_report: DbDiagnosticReport | None = None,
) -> AppContext:
    """Instantiate database, repositories, GitOps, SSE broker, and orchestrator services."""
    token = "<DIACHEIRISI_DATA_DIR>"
    db_path = Path(config.storage.database.replace(token, str(data_dir)))
    artifacts_dir = Path(config.storage.artifacts.replace(token, str(data_dir)))
    worktrees_dir = Path(config.workspace.root.replace(token, str(data_dir)))

    db = Database(db_path)
    artifacts = ArtifactStore(artifacts_dir)
    journal = CommandJournal(db)
    idempotency = IdempotencyStore(db)
    audit = AuditRepository(db)
    projects = ProjectRepository(db)
    tasks = TaskRepository(db)
    runtime_repo = RuntimeRepository(db)
    approvals_repo = ApprovalRepository(db)
    usage_repo = UsageRepository(db)
    events_repo = EventRepository(db)
    settings_repo = SettingsRepository(db)
    sessions_repo = SessionRepository(db)
    workflows_repo = WorkflowRepository(db)
    leases_repo = LeaseRepository(db)
    gates_repo = GateRepository(db)
    budgets_repo = BudgetRepository(db)
    integration_repo = IntegrationRepository(db)
    templates_repo = TemplateRepository(db)
    plans_repo = PlanRepository(db)
    snapshots_repo = SnapshotRepository(db)
    messages_repo = MessageRepository(db)
    handoffs_repo = HandoffRepository(db)
    alerts_repo = AlertRepository(db)
    external_repo = ExternalSessionRepository(db)
    retention_manager = RetentionManager(db=db, artifacts=artifacts, audit=audit, data_dir=data_dir)
    git = GitCli()

    broker = EventBroker(
        db,
        events_repo,
        max_payload_bytes=config.monitoring.output_max_bytes_per_item + 65_536,
    )
    usage_service = UsageService(
        db=db,
        usage_repo=usage_repo,
        runtime_repo=runtime_repo,
        artifacts=artifacts,
        broker=broker,
        tasks_repo=tasks,
        budgets_repo=budgets_repo,
    )

    ctx_ref: list[AppContext] = []
    runtime_ref: list[RuntimeService] = []
    control_ref: list[ControlService] = []

    def _config_getter() -> DiacheirisiConfig:
        """Return active configuration reflecting hot updates."""
        return ctx_ref[0].config if ctx_ref else config

    notification_service = NotificationService(
        db=db,
        alerts_repo=alerts_repo,
        external_repo=external_repo,
        audit_repo=audit,
        config_getter=_config_getter,
    )

    def _adapter_getter() -> CodingRuntimeAdapter | None:
        """Return the currently active CodingRuntimeAdapter instance."""
        return runtime_ref[0].adapter if runtime_ref else adapter

    async def _policy_getter(thread_id: str) -> EffectivePolicy:
        """Compute intersected effective policy for the given internal thread ID."""
        return await runtime_ref[0].effective_policy_for_thread(thread_id)

    def _halt_admission(reason: str) -> None:
        """Halt new task admission fail-closed via ControlService."""
        if control_ref:
            control_ref[0].halt_admission(reason)

    lease_service = LeaseService(
        db=db,
        leases_repo=leases_repo,
        tasks_repo=tasks,
        broker=broker,
        config_getter=_config_getter,
        runtime_connected_getter=lambda: runtime_ref[0].is_connected if runtime_ref else False,
    )
    budget_service = BudgetService(
        db=db,
        budgets_repo=budgets_repo,
        projects_repo=projects,
        broker=broker,
        config_getter=_config_getter,
    )
    usage_service.bind_budget_controls(
        tasks_repo=tasks,
        budgets_repo=budgets_repo,
        budget_service=budget_service,
    )

    approval_service = ApprovalService(
        db=db,
        approvals_repo=approvals_repo,
        runtime_repo=runtime_repo,
        settings_repo=settings_repo,
        audit_repo=audit,
        broker=broker,
        adapter_getter=_adapter_getter,
        policy_getter=_policy_getter,
        halt_admission_cb=_halt_admission,
    )

    def _diagnostic_reason() -> str | None:
        """Return read-only diagnostic mode reason when enabled, else None."""
        if not diagnostic_readonly:
            return None
        if diagnostic_report is not None and not diagnostic_report.healthy:
            return "Database integrity check failed; read-only diagnostic mode"
        return "Read-only diagnostic mode"

    runtime_service = RuntimeService(
        config=config,
        db=db,
        journal=journal,
        projects_repo=projects,
        tasks_repo=tasks,
        runtime_repo=runtime_repo,
        approvals_repo=approvals_repo,
        settings_repo=settings_repo,
        artifacts=artifacts,
        audit_repo=audit,
        broker=broker,
        usage_service=usage_service,
        approval_service=approval_service,
        git=git,
        worktrees_root=worktrees_dir,
        adapter=adapter,
        admission_halted_getter=lambda: (
            control_ref[0].admission_halted_reason if control_ref else None
        ),
        lease_service=lease_service,
        budget_service=budget_service,
        data_dir=data_dir,
        external_repo=external_repo,
        usage_repo=usage_repo,
        notification_service=notification_service,
        halt_admission_cb=_halt_admission,
        diagnostic_reason_getter=_diagnostic_reason,
    )
    runtime_ref.append(runtime_service)
    budget_service.set_interrupt_run_cb(runtime_service.interrupt_run_active)

    reviewer_service = ReviewerService(
        db=db,
        gates_repo=gates_repo,
        artifacts=artifacts,
        audit_repo=audit,
        broker=broker,
        git=git,
        adapter_getter=_adapter_getter,
        turn_sync_lock=runtime_service.turn_sync_lock,
        config_getter=_config_getter,
    )
    gate_service = GateService(
        db=db,
        gates_repo=gates_repo,
        projects_repo=projects,
        tasks_repo=tasks,
        artifacts=artifacts,
        audit_repo=audit,
        broker=broker,
        git=git,
        worktrees_root=worktrees_dir,
        adapter_getter=_adapter_getter,
        capabilities_getter=lambda: runtime_service.capabilities,
        reviewer_service=reviewer_service,
        lease_service=lease_service,
    )
    scheduler_service = SchedulerService(
        db=db,
        journal=journal,
        projects_repo=projects,
        tasks_repo=tasks,
        workflows_repo=workflows_repo,
        leases_repo=leases_repo,
        settings_repo=settings_repo,
        audit_repo=audit,
        broker=broker,
        lease_service=lease_service,
        budget_service=budget_service,
        dispatcher=runtime_service.dispatcher,
        config_getter=_config_getter,
        runtime_ready_getter=lambda: runtime_service.is_connected,
        account_ready_getter=lambda: runtime_service.is_account_ready,
        connection_generation_getter=lambda: runtime_service.connection_generation,
        admission_halted_getter=lambda: (
            control_ref[0].admission_halted_reason if control_ref else None
        ),
        setup_reason_getter=lambda: runtime_service.setup_reason,
        quota_exhausted_getter=lambda: runtime_service.is_quota_exhausted,
        active_native_children_getter=runtime_service.active_native_children,
        isolated_no_native_adapter_available_getter=(
            runtime_service.isolated_no_native_adapter_available
        ),
        capabilities_getter=lambda: runtime_service.capabilities,
    )
    runtime_service.bind_p2_services(
        lease_service=lease_service,
        budget_service=budget_service,
        gate_service=gate_service,
        reviewer_event_cb=reviewer_service.handle_runtime_event,
        scheduler_wakeup_cb=scheduler_service.request_schedule,
    )

    async def _interrupt_attempt_cb(attempt_id: str, reason: str) -> object:
        """Interrupt a single active attempt cleanly from RunService."""
        return await runtime_service.interrupt_attempt(
            attempt_id, InterruptTurnRequest(reason=reason), actor="system:run"
        )

    run_service = RunService(
        db=db,
        projects_repo=projects,
        tasks_repo=tasks,
        workflows_repo=workflows_repo,
        leases_repo=leases_repo,
        gates_repo=gates_repo,
        integration_repo=integration_repo,
        approvals_repo=approvals_repo,
        runtime_repo=runtime_repo,
        usage_repo=usage_repo,
        settings_repo=settings_repo,
        audit_repo=audit,
        broker=broker,
        git=git,
        budget_service=budget_service,
        lease_service=lease_service,
        scheduler_service=scheduler_service,
        task_lifecycle=runtime_service.task_lifecycle,
        interrupt_attempt_cb=_interrupt_attempt_cb,
        auth_required_getter=lambda: not runtime_service.is_account_ready,
        admission_halted_getter=lambda: (
            control_ref[0].admission_halted_reason if control_ref else None
        ),
        quota_exhausted_getter=lambda: runtime_service.is_quota_exhausted,
    )
    integration_service = IntegrationService(
        db=db,
        projects_repo=projects,
        tasks_repo=tasks,
        workflows_repo=workflows_repo,
        gates_repo=gates_repo,
        integration_repo=integration_repo,
        leases_repo=leases_repo,
        usage_repo=usage_repo,
        artifacts=artifacts,
        audit_repo=audit,
        broker=broker,
        git=git,
        worktrees_root=worktrees_dir,
        config_getter=_config_getter,
        lease_service=lease_service,
        gate_service=gate_service,
        policy_for_run_getter=runtime_service.effective_policy_for_run,
    )

    control_service = ControlService(
        db=db,
        settings_repo=settings_repo,
        audit_repo=audit,
        broker=broker,
        interrupt_all_cb=runtime_service.interrupt_all_active,
        active_turn_count_cb=runtime_service.active_turn_count,
    )
    control_ref.append(control_service)

    snapshot_service = SnapshotService(
        db=db,
        projects_repo=projects,
        tasks_repo=tasks,
        workflows_repo=workflows_repo,
        snapshots_repo=snapshots_repo,
        gates_repo=gates_repo,
        audit_repo=audit,
        broker=broker,
        git=git,
        worktrees_root=worktrees_dir,
        gate_service=gate_service,
        config_getter=_config_getter,
        policy_for_run_getter=runtime_service.effective_policy_for_run,
        scheduler_wakeup_cb=scheduler_service.request_schedule,
    )
    scheduler_service.bind_p3_services(
        snapshots_repo=snapshots_repo,
        handoffs_repo=handoffs_repo,
        snapshot_service=snapshot_service,
    )
    run_service.bind_p3_services(
        snapshots_repo=snapshots_repo,
        plans_repo=plans_repo,
        messages_repo=messages_repo,
    )
    planner_service = PlannerService(
        db=db,
        projects_repo=projects,
        tasks_repo=tasks,
        workflows_repo=workflows_repo,
        plans_repo=plans_repo,
        templates_repo=templates_repo,
        gates_repo=gates_repo,
        runtime_repo=runtime_repo,
        audit_repo=audit,
        broker=broker,
        git=git,
        budget_service=budget_service,
        scheduler_service=scheduler_service,
        config_getter=_config_getter,
        adapter_getter=_adapter_getter,
        runtime_host_id_getter=lambda: runtime_service.runtime_host_id,
        account_scope_getter=lambda: runtime_service.account_scope,
        policy_for_run_getter=runtime_service.effective_policy_for_run,
        get_run_detail_cb=run_service.get_run_detail,
        turn_sync_lock=runtime_service.turn_sync_lock,
    )
    replan_service = ReplanService(
        db=db,
        projects_repo=projects,
        tasks_repo=tasks,
        workflows_repo=workflows_repo,
        plans_repo=plans_repo,
        snapshots_repo=snapshots_repo,
        gates_repo=gates_repo,
        integration_repo=integration_repo,
        runtime_repo=runtime_repo,
        audit_repo=audit,
        broker=broker,
        lease_service=lease_service,
        budget_service=budget_service,
        planner_service=planner_service,
        scheduler_service=scheduler_service,
        task_lifecycle=runtime_service.task_lifecycle,
        turn_controls=runtime_service.turn_controls,
        config_getter=_config_getter,
        policy_for_run_getter=runtime_service.effective_policy_for_run,
        get_run_detail_cb=run_service.get_run_detail,
        turn_sync_lock=runtime_service.turn_sync_lock,
    )
    handoff_service = HandoffService(
        db=db,
        projects_repo=projects,
        tasks_repo=tasks,
        handoffs_repo=handoffs_repo,
        messages_repo=messages_repo,
        gates_repo=gates_repo,
        runtime_repo=runtime_repo,
        settings_repo=settings_repo,
        artifacts=artifacts,
        audit_repo=audit,
        broker=broker,
        git=git,
        lease_service=lease_service,
        budget_service=budget_service,
        scheduler_service=scheduler_service,
        dispatcher=runtime_service.dispatcher,
        turn_controls=runtime_service.turn_controls,
        task_lifecycle=runtime_service.task_lifecycle,
        admission_halted_getter=lambda: (
            control_ref[0].admission_halted_reason if control_ref else None
        ),
        setup_reason_getter=lambda: runtime_service.setup_reason,
        turn_sync_lock=runtime_service.turn_sync_lock,
    )

    async def _invalidate_downstream_cb(
        run_id: str,
        changed_task_ids: Sequence[str],
        changed_artifact_ids: Sequence[str],
        reason: str,
        source_ref: str | None,
    ) -> object:
        """Delegate downstream STALE propagation to ReplanService."""
        return await replan_service.invalidate_downstream(
            run_id,
            changed_task_ids=changed_task_ids,
            changed_artifact_ids=changed_artifact_ids,
            reason=reason,
            source_ref=source_ref,
        )

    message_service = MessageBusService(
        db=db,
        projects_repo=projects,
        tasks_repo=tasks,
        messages_repo=messages_repo,
        runtime_repo=runtime_repo,
        settings_repo=settings_repo,
        audit_repo=audit,
        broker=broker,
        turn_controls=runtime_service.turn_controls,
        invalidate_downstream_cb=_invalidate_downstream_cb,
    )

    async def _handoff_action_cb(task_id: str, reason: str, actor: str) -> object:
        """Delegate POST /tasks/{id}/actions action='handoff' to HandoffService."""
        return await handoff_service.handoff_task(task_id, reason=reason, actor=actor)

    async def _extract_messages_cb(
        task: TaskRecord, attempt: AttemptRecord, contract: AgentResultContract
    ) -> object:
        """Delegate untrusted BLOCKER/QUESTION extraction to MessageBusService."""
        return await message_service.extract_from_agent_contract(
            task=task, attempt=attempt, contract=contract
        )

    runtime_service.bind_p3_services(
        workflows_repo=workflows_repo,
        snapshots_repo=snapshots_repo,
        handoffs_repo=handoffs_repo,
        planner_event_cb=planner_service.handle_runtime_event,
        handoff_cb=_handoff_action_cb,
        invalidate_downstream_cb=_invalidate_downstream_cb,
        extract_messages_cb=_extract_messages_cb,
    )

    alert_service = AlertService(
        db=db,
        data_dir=data_dir,
        alerts_repo=alerts_repo,
        projects_repo=projects,
        tasks_repo=tasks,
        runtime_repo=runtime_repo,
        approvals_repo=approvals_repo,
        gates_repo=gates_repo,
        budgets_repo=budgets_repo,
        usage_repo=usage_repo,
        external_repo=external_repo,
        audit_repo=audit,
        broker=broker,
        config_getter=_config_getter,
        runtime_healthy_getter=lambda: (
            runtime_service.is_connected,
            runtime_service.setup_reason,
        ),
        notification_service=notification_service,
    )

    def _policy_for_project_task(
        project: Project, task: TaskRecord | None, run: WorkflowRunRecord | None
    ) -> EffectivePolicy:
        """Compute effective policy for supervisor targeting project, run, or task."""
        if task is not None and run is not None:
            return compute_effective_policy_for_run_task(
                _config_getter().policy, project, run, task
            )
        if run is not None:
            return runtime_service.effective_policy_for_run(project, run)
        policy_cfg = _config_getter().policy
        return intersect_policy_layers(
            (
                PolicyLayer(
                    layer_name="global",
                    allow_persistent_grants=policy_cfg.allow_persistent_permission_grant,
                    approval_profile=policy_cfg.approval_profile,
                    scope_enforcement=policy_cfg.default_scope_enforcement,
                    execution_trust=policy_cfg.default_execution_trust,
                    deny_unknown_approval=policy_cfg.deny_unknown_approval,
                    auto_pause_on_critical_alert=policy_cfg.auto_pause_on_critical_alert,
                ),
                PolicyLayer(
                    layer_name=f"project:{project.id}",
                    approval_profile=project.approval_profile,
                    execution_trust=project.execution_trust,
                    auto_pause_on_critical_alert=False,
                ),
            )
        )

    supervisor_service = SupervisorService(
        db=db,
        alerts_repo=alerts_repo,
        projects_repo=projects,
        tasks_repo=tasks,
        runtime_repo=runtime_repo,
        gates_repo=gates_repo,
        audit_repo=audit,
        broker=broker,
        usage_service=usage_service,
        turn_controls=runtime_service.turn_controls,
        task_lifecycle=runtime_service.task_lifecycle,
        handoff_service=handoff_service,
        replan_service=replan_service,
        gate_service=gate_service,
        config_getter=_config_getter,
        adapter_getter=_adapter_getter,
        runtime_host_id_getter=lambda: runtime_service.runtime_host_id,
        account_scope_getter=lambda: runtime_service.account_scope,
        connection_generation_getter=lambda: runtime_service.connection_generation,
        quota_used_percent_getter=lambda: runtime_service.quota_five_hour_used_percent,
        policy_for_project_task=_policy_for_project_task,
        turn_sync_lock=runtime_service.turn_sync_lock,
        default_cwd=worktrees_dir,
    )
    analytics_service = AnalyticsService(
        usage_repo=usage_repo,
        approvals_repo=approvals_repo,
        tasks_repo=tasks,
        gates_repo=gates_repo,
        integration_repo=integration_repo,
        projects_repo=projects,
        snapshots_repo=snapshots_repo,
        artifacts=artifacts,
        config_getter=_config_getter,
        rate_limit_getter=lambda: runtime_service.latest_rate_limit,
    )
    alert_service.bind_callbacks(
        supervisor_cb=supervisor_service.on_alert_opened,
        scheduler_wakeup_cb=scheduler_service.request_schedule,
    )
    scheduler_service.bind_p4_services(
        alert_auto_pause_getter=alert_service.has_active_auto_pause,
        active_supervisor_attempts_getter=supervisor_service.active_attempts_info,
    )
    run_service.bind_p4_hooks(alert_auto_pause_getter=alert_service.has_active_auto_pause)
    runtime_service.task_lifecycle.bind_p4_hooks(
        alert_auto_pause_getter=alert_service.has_active_auto_pause
    )
    runtime_service.bind_p4_services(
        external_repo=external_repo,
        usage_repo=usage_repo,
        alert_service=alert_service,
        supervisor_event_cb=supervisor_service.handle_runtime_event,
        notification_service=notification_service,
    )

    recovery_service = RecoveryService(
        db=db,
        journal=journal,
        approvals_repo=approvals_repo,
        projects_repo=projects,
        tasks_repo=tasks,
        runtime_repo=runtime_repo,
        settings_repo=settings_repo,
        audit_repo=audit,
        broker=broker,
        git=git,
        worktrees_root=worktrees_dir,
        adapter_getter=_adapter_getter,
        halt_admission_cb=_halt_admission,
        connection_id_getter=lambda: runtime_ref[0].current_connection_id if runtime_ref else None,
        lease_service=lease_service,
        budget_service=budget_service,
        host_mode_getter=lambda: runtime_service.host_mode,
        runtime_identity_getter=lambda: runtime_service.runtime_identity,
        detached_reattached_getter=lambda: runtime_service.detached_reattached,
        usage_service=usage_service,
        register_thread_task_cb=runtime_service.register_thread_task,
        start_watchdog_cb=runtime_service.start_watchdog,
        alert_service=alert_service,
        account_scope_getter=lambda: runtime_service.account_scope,
    )

    ctx = AppContext(
        config=config,
        data_dir=data_dir,
        db=db,
        artifacts=artifacts,
        journal=journal,
        idempotency=idempotency,
        audit=audit,
        projects=projects,
        tasks=tasks,
        runtime_repo=runtime_repo,
        approvals_repo=approvals_repo,
        usage_repo=usage_repo,
        events_repo=events_repo,
        settings_repo=settings_repo,
        sessions_repo=sessions_repo,
        workflows_repo=workflows_repo,
        leases_repo=leases_repo,
        gates_repo=gates_repo,
        budgets_repo=budgets_repo,
        integration_repo=integration_repo,
        templates_repo=templates_repo,
        plans_repo=plans_repo,
        snapshots_repo=snapshots_repo,
        messages_repo=messages_repo,
        handoffs_repo=handoffs_repo,
        alerts_repo=alerts_repo,
        external_repo=external_repo,
        git=git,
        broker=broker,
        usage_service=usage_service,
        approval_service=approval_service,
        runtime_service=runtime_service,
        recovery_service=recovery_service,
        control_service=control_service,
        lease_service=lease_service,
        budget_service=budget_service,
        reviewer_service=reviewer_service,
        gate_service=gate_service,
        scheduler_service=scheduler_service,
        run_service=run_service,
        integration_service=integration_service,
        snapshot_service=snapshot_service,
        planner_service=planner_service,
        replan_service=replan_service,
        handoff_service=handoff_service,
        message_service=message_service,
        notification_service=notification_service,
        alert_service=alert_service,
        supervisor_service=supervisor_service,
        analytics_service=analytics_service,
        retention_manager=retention_manager,
        diagnostic_readonly=diagnostic_readonly,
        diagnostic_report=diagnostic_report,
    )
    ctx_ref.append(ctx)
    return ctx


def create_app(
    config: DiacheirisiConfig | None = None,
    *,
    adapter: CodingRuntimeAdapter | None = None,
    data_dir: Path | None = None,
    pairing_url_callback: Callable[[str], None] | None = None,
    static_dir: Path | None = None,
    diagnostic_readonly: bool = False,
) -> FastAPI:
    """Build and configure the FastAPI control-plane application with lifespan lifecycle."""
    configure_logging()
    effective_config = DiacheirisiConfig() if config is None else config
    resolved_data_dir = (
        Path(data_dir).resolve()
        if data_dir is not None
        else Path.home() / ".local" / "share" / "diacheirisi"
    )
    resolved_static = _STATIC_DIR if static_dir is None else static_dir

    async def _approval_expiry_loop(ctx: AppContext) -> None:
        """Periodically expire stale pending approvals fail-closed every 15 seconds."""
        while True:
            await asyncio.sleep(15.0)
            try:
                await ctx.approval_service.expire_stale_pending()
            except DiacheirisiError as exc:
                _LOG.warning("approval.expiry_sweep_failed", code=exc.code, error=exc.message)

    @asynccontextmanager
    async def _lifespan(app: FastAPI) -> AsyncGenerator[None]:
        """Open SQLite, apply migrations, sweep artifacts, connect runtime, and reconcile."""
        resolved_data_dir.mkdir(parents=True, exist_ok=True)
        db_path = Path(
            effective_config.storage.database.replace(
                "<DIACHEIRISI_DATA_DIR>", str(resolved_data_dir)
            )
        )
        diag = diagnose_sqlite_integrity(db_path, data_dir=resolved_data_dir)
        if not diagnostic_readonly and diag.exists and not diag.healthy:
            raise StorageError(
                f"{diag.detail}. Run `diacheirisi restore` or start with --diagnostic-readonly."
            )

        ctx = _build_context(
            effective_config,
            data_dir=resolved_data_dir,
            adapter=adapter,
            diagnostic_readonly=diagnostic_readonly,
            diagnostic_report=diag,
        )
        app.state.ctx = ctx
        app.state.bound_port = effective_config.server.port
        app.state.diagnostic_readonly = diagnostic_readonly

        if diagnostic_readonly:
            diag_reason = (
                "Database integrity check failed; read-only diagnostic mode"
                if not diag.healthy
                else "Read-only diagnostic mode"
            )
            ctx.control_service.halt_admission(diag_reason)
            _LOG.warning("server.diagnostic_readonly", db_healthy=diag.healthy, reason=diag_reason)
            if pairing_url_callback is not None:
                pairing_url_callback(
                    f"http://{effective_config.server.host}:{effective_config.server.port}/setup"
                )
            try:
                yield
            finally:
                ctx.git.close()
            return

        expiry_task: asyncio.Task[None] | None = None
        await ctx.db.open()
        try:
            await apply_migrations(ctx.db)
            seed_now = datetime.now(UTC)
            builtin_records = [
                WorkflowTemplateRecord(
                    id=new_ulid("tmpl"),
                    name=tmpl.name,
                    category=tmpl.category.value,
                    version=tmpl.version,
                    description=tmpl.description,
                    definition_json=tmpl.definition.model_dump_json(by_alias=True),
                    definition_hash=tmpl.definition_hash,
                    is_builtin=True,
                    created_by="system:builtin",
                    created_at=seed_now,
                    updated_at=seed_now,
                )
                for tmpl in BUILTIN_WORKFLOW_TEMPLATES
            ]
            async with ctx.db.write_tx() as tx:
                await ctx.templates_repo.ensure_builtin_templates(tx, builtin_records, now=seed_now)
            referenced = await ctx.artifacts.list_referenced_sha256s(ctx.db)
            await ctx.artifacts.sweep_orphans(referenced)
            await ctx.usage_service.rehydrate_from_db()
            await ctx.alert_service.rehydrate_auto_pause()
            await ctx.runtime_service.connect_runtime()
            try:
                await ctx.recovery_service.reconcile_startup(
                    current_generation=ctx.runtime_service.connection_generation
                )
            except DiacheirisiError as exc:
                ctx.control_service.halt_admission(f"Startup recovery failed closed: {exc.message}")
                _LOG.error("startup.reconcile_failed", code=exc.code, error=exc.message)

            ctx.lease_service.start()
            ctx.scheduler_service.start()
            ctx.alert_service.start()
            ctx.scheduler_service.request_schedule()
            expiry_task = asyncio.create_task(_approval_expiry_loop(ctx))
            if effective_config.server.require_local_session and pairing_url_callback is not None:
                raw_token, _expires = await issue_bootstrap_token(ctx.db, ctx.sessions_repo)
                pairing_url_callback(
                    build_pairing_url(
                        host=effective_config.server.host,
                        port=effective_config.server.port,
                        raw_token=raw_token,
                    )
                )
            yield
        finally:
            if expiry_task is not None and not expiry_task.done():
                expiry_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await expiry_task
            await ctx.supervisor_service.stop()
            await ctx.planner_service.stop()
            await ctx.reviewer_service.stop()
            await ctx.alert_service.stop()
            await ctx.scheduler_service.stop()
            await ctx.snapshot_service.stop()
            await ctx.lease_service.stop()
            await ctx.control_service.shutdown()
            ctx.broker.close_all_subscribers()
            await ctx.runtime_service.disconnect_runtime(reason="shutdown")
            ctx.git.close()
            await ctx.db.close()

    async def _handle_storage_error(request: Request, exc: Exception) -> Response:
        """Halt admission fail-closed on StorageError before returning 503 STORAGE_ERROR."""
        if isinstance(exc, StorageError):
            ctx_obj: object = getattr(request.app.state, "ctx", None)
            if isinstance(ctx_obj, AppContext):
                ctx_obj.control_service.halt_admission(f"Storage failure: {exc.message}")
        return await diacheirisi_exception_handler(request, exc)

    app = FastAPI(
        title="Diacheirisi Control Plane",
        version="0.1.0",
        lifespan=_lifespan,
    )

    @app.middleware("http")
    async def _diagnostic_readonly_guard(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        """Block mutating and non-diagnostic API endpoints fail-closed in diagnostic mode."""
        if getattr(request.app.state, "diagnostic_readonly", False) and request.url.path.startswith(
            "/api/"
        ):
            is_mutating = request.method.upper() in {"POST", "PUT", "PATCH", "DELETE"}
            is_allowed_read = request.method.upper() == "GET" and request.url.path in {
                "/api/v1/health",
                "/api/v1/setup",
            }
            if is_mutating or not is_allowed_read:
                return await diacheirisi_exception_handler(
                    request,
                    StorageError(
                        "Database integrity check failed; read-only diagnostic mode "
                        "(mutations and database queries are disabled)"
                    ),
                )
        return await call_next(request)

    app.add_middleware(SecurityMiddleware, server_config=effective_config.server)
    app.add_exception_handler(StorageError, _handle_storage_error)
    app.add_exception_handler(DiacheirisiError, diacheirisi_exception_handler)
    app.include_router(build_api_v1_router())

    assets_dir = resolved_static / "assets"
    if assets_dir.is_dir():
        app.mount("/assets", StaticFiles(directory=str(assets_dir)), name="spa-assets")

    @app.get("/{full_path:path}", include_in_schema=False)
    async def serve_spa(request: Request, full_path: str) -> Response:
        """Serve built SPA assets or index.html fallback while keeping /api/* 404 strict."""
        if full_path.startswith("api/") or full_path == "api":
            raise HTTPException(status_code=404, detail="API route not found")
        if full_path:
            candidate = (resolved_static / full_path).resolve()
            if candidate.is_relative_to(resolved_static.resolve()) and candidate.is_file():
                return FileResponse(candidate)
        index_path = resolved_static / "index.html"
        if index_path.is_file():
            return FileResponse(index_path)
        _ = request
        return Response(content="Diacheirisi UI bundle not found", status_code=404)

    return app
