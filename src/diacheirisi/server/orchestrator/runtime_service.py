"""Runtime lifecycle, connection management, watchdogs, and policy resolution."""

from __future__ import annotations

import asyncio
import contextlib
import os
import secrets
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import structlog

from diacheirisi.codex_adapter._wire import derive_account_scope
from diacheirisi.codex_adapter.capability import build_runtime_capabilities
from diacheirisi.codex_adapter.log_watcher import ObservedLogWatcher
from diacheirisi.codex_adapter.protocol import (
    AccountSummary,
    CodingRuntimeAdapter,
    RateLimitSnapshot,
    RuntimeEvent,
)
from diacheirisi.codex_adapter.socket_adapter import SocketCodexAdapter
from diacheirisi.codex_adapter.stdio_adapter import BaseJsonRpcCodexAdapter
from diacheirisi.core.policy import EffectivePolicy, PolicyLayer, intersect_policy_layers
from diacheirisi.core.scheduler import ActiveAttemptInfo
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.schemas.analytics import ExternalSessionSummary
from diacheirisi.schemas.api import (
    AttemptResponse,
    CreateTaskRequest,
    FollowUpTurnRequest,
    HealthResponse,
    InterruptTurnRequest,
    ObservedStatusResponse,
    RuntimeStatusResponse,
    SteerTurnRequest,
    TaskActionRequest,
    TaskResponse,
    UpdateTaskRequest,
)
from diacheirisi.schemas.config import DiacheirisiConfig, PolicyConfig
from diacheirisi.schemas.domain import AgentResultContract, Project, RuntimeCapabilities
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    CapabilityState,
    ExecutionTrust,
    RuntimeHostMode,
    ScopeEnforcement,
    Severity,
)
from diacheirisi.schemas.errors import (
    DiacheirisiError,
    NotFoundError,
    RateLimitedError,
    SetupRequiredError,
    StateConflictError,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.server.orchestrator._dispatch_ops import DispatchCoordinator
from diacheirisi.server.orchestrator._runtime_events import RuntimeEventProcessor
from diacheirisi.server.orchestrator._runtime_external import (
    build_log_watcher_from_db,
    import_external_threads_impl,
    poll_observed_logs_impl,
    prepare_runtime_adapter,
    resolve_observed_logs_root,
)
from diacheirisi.server.orchestrator._turn_controls import TurnControlService
from diacheirisi.server.orchestrator.alert_service import AlertService
from diacheirisi.server.orchestrator.approval_service import ApprovalService
from diacheirisi.server.orchestrator.budget_service import BudgetService
from diacheirisi.server.orchestrator.gate_service import GateService
from diacheirisi.server.orchestrator.lease_service import LeaseService
from diacheirisi.server.orchestrator.notification_service import NotificationService
from diacheirisi.server.orchestrator.task_service import (
    TaskLifecycleService,
    build_attempt_response,
)
from diacheirisi.server.orchestrator.usage_service import UsageService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.journal import CommandJournal
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.external_sessions import ExternalSessionRepository
from diacheirisi.store.repos.handoffs import HandoffRepository
from diacheirisi.store.repos.projects import ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.settings import SettingsRepository
from diacheirisi.store.repos.snapshots import SnapshotRepository
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository
from diacheirisi.store.repos.usage import UsageRepository
from diacheirisi.store.repos.workflows import WorkflowRepository

_LOG = structlog.get_logger(__name__)
RESTART_WARNING_TEXT = "Restarting Diacheirisi stops running agents."
DETACHED_RESTART_WARNING_TEXT = (
    "Detached Codex host survives Diacheirisi restarts; active turns continue running."
)
_RATE_LIMIT_POLL_SECONDS = 30.0
_OBSERVED_POLL_SECONDS = 10.0
_QUOTA_ERROR_MARKERS = (
    "rate limit",
    "rate_limit",
    "ratelimit",
    "quota",
    "usage limit",
    "usage_limit",
    "usagelimitexceeded",
    "too many requests",
    "429",
)


def _is_quota_text(text: str) -> bool:
    """Return True when an error string indicates upstream quota or 429 rate limiting."""
    lowered = text.lower()
    return any(marker in lowered for marker in _QUOTA_ERROR_MARKERS)


def _extract_quota_error_from_event(event: RuntimeEvent) -> str | None:
    """Extract a quota/rate-limit error message from failed turn or error events."""
    raw_params = event.payload.get("params")
    params = (
        {str(k): v for k, v in cast("dict[object, object]", raw_params).items()}
        if isinstance(raw_params, dict)
        else {}
    )
    err_obj: object = None
    if event.method == "turn/completed":
        raw_turn = params.get("turn")
        if isinstance(raw_turn, dict):
            turn_map = {str(k): v for k, v in cast("dict[object, object]", raw_turn).items()}
            if str(turn_map.get("status", "")).lower() == "failed":
                err_obj = turn_map.get("error")
    elif event.method in {"error", "codex/event/error"}:
        err_obj = params.get("error") or params.get("message")
    if err_obj is None:
        return None
    if isinstance(err_obj, dict):
        err_map = {str(k): v for k, v in cast("dict[object, object]", err_obj).items()}
        parts = [
            str(err_map.get(k))
            for k in ("message", "codexErrorInfo", "errorCode", "code")
            if err_map.get(k) is not None
        ]
        detail = " ".join(parts) if parts else str(err_map)
    else:
        detail = str(err_obj)
    return detail if _is_quota_text(detail) else None


def _build_global_policy_layer(policy_cfg: PolicyConfig) -> PolicyLayer:
    """Construct the global baseline PolicyLayer from PolicyConfig."""
    return PolicyLayer(
        layer_name="global",
        allow_persistent_grants=policy_cfg.allow_persistent_permission_grant,
        denied_paths=frozenset({".git/**", ".env*"}),
        approval_profile=policy_cfg.approval_profile,
        scope_enforcement=policy_cfg.default_scope_enforcement,
        execution_trust=policy_cfg.default_execution_trust,
        deny_unknown_approval=policy_cfg.deny_unknown_approval,
        auto_pause_on_critical_alert=policy_cfg.auto_pause_on_critical_alert,
    )


def _build_run_policy_layer(run: WorkflowRunRecord) -> PolicyLayer:
    """Build a PolicyLayer representing run-level governance and overrides."""
    raw = run.policy_overrides
    approval = run.approval_profile
    raw_ap = raw.get("approvalProfile")
    if isinstance(raw_ap, str):
        with contextlib.suppress(ValueError):
            approval = ApprovalProfile(raw_ap)
    trust = ExecutionTrust.TRUSTED_HOST
    raw_trust = raw.get("executionTrust")
    if isinstance(raw_trust, str):
        with contextlib.suppress(ValueError):
            trust = ExecutionTrust(raw_trust)
    scope_enf = ScopeEnforcement.ADVISORY
    raw_scope = raw.get("scopeEnforcement")
    if isinstance(raw_scope, str):
        with contextlib.suppress(ValueError):
            scope_enf = ScopeEnforcement(raw_scope)
    denied: list[str] = [".git/**", ".env*"]
    raw_denied = raw.get("deniedPaths")
    if isinstance(raw_denied, list):
        for entry in cast("list[object]", raw_denied):
            if isinstance(entry, str):
                denied.append(entry)
    return PolicyLayer(
        layer_name=f"run:{run.id}",
        allow_write=bool(raw.get("allowWrite", True)),
        allow_network=bool(raw.get("allowNetwork", True)),
        allow_persistent_grants=bool(raw.get("allowPersistentGrants", True)),
        allow_waive_gate=bool(raw.get("allowWaiveGate", True)),
        allow_target_apply=bool(raw.get("allowTargetApply", True)),
        denied_paths=frozenset(denied),
        approval_profile=approval,
        scope_enforcement=scope_enf,
        execution_trust=trust,
        auto_pause_on_critical_alert=bool(raw.get("autoPauseOnCriticalAlert", False)),
    )


def _build_task_policy_layer(task: TaskRecord) -> PolicyLayer:
    """Build task-level scope PolicyLayer without tightening execution trust."""
    return PolicyLayer(
        layer_name=f"task:{task.id}",
        denied_paths=frozenset(task.contract.scope.denied_paths),
        scope_enforcement=task.contract.scope.enforcement,
        # Task contracts do not override execution_trust; preserve global/project/run trust.
        execution_trust=ExecutionTrust.TRUSTED_HOST,
        auto_pause_on_critical_alert=False,
    )


def compute_effective_policy_for_run_task(
    policy_cfg: PolicyConfig,
    project: Project,
    run: WorkflowRunRecord,
    task: TaskRecord,
) -> EffectivePolicy:
    """Compute strict policy intersection across global, project, run, and task layers."""
    global_layer = _build_global_policy_layer(policy_cfg)
    project_layer = PolicyLayer(
        layer_name=f"project:{project.id}",
        approval_profile=project.approval_profile,
        execution_trust=project.execution_trust,
        auto_pause_on_critical_alert=False,
    )
    run_layer = _build_run_policy_layer(run)
    task_layer = _build_task_policy_layer(task)
    return intersect_policy_layers((global_layer, project_layer, run_layer, task_layer))


class RuntimeService:
    """Top-level P1 orchestrator service managing Codex runtime, tasks, and attempts."""

    def __init__(
        self,
        *,
        config: DiacheirisiConfig,
        db: Database,
        journal: CommandJournal,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        runtime_repo: RuntimeRepository,
        approvals_repo: ApprovalRepository,
        settings_repo: SettingsRepository,
        artifacts: ArtifactStore,
        audit_repo: AuditRepository,
        broker: EventBroker,
        usage_service: UsageService,
        approval_service: ApprovalService,
        git: GitCli,
        worktrees_root: Path,
        adapter: CodingRuntimeAdapter | None = None,
        admission_halted_getter: Callable[[], str | None],
        lease_service: LeaseService | None = None,
        budget_service: BudgetService | None = None,
        data_dir: Path | None = None,
        external_repo: ExternalSessionRepository | None = None,
        usage_repo: UsageRepository | None = None,
        notification_service: NotificationService | None = None,
        halt_admission_cb: Callable[[str], None] | None = None,
        diagnostic_reason_getter: Callable[[], str | None] | None = None,
    ) -> None:
        """Initialize RuntimeService and sub-coordinators."""
        self._config = config
        self._db = db
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._runtime_repo = runtime_repo
        self._settings_repo = settings_repo
        self._audit_repo = audit_repo
        self._broker = broker
        self._approval_service = approval_service
        self._admission_halted_getter = admission_halted_getter
        self._worktrees_root = worktrees_root
        self._data_dir = data_dir or worktrees_root.parent
        self._external_repo = external_repo
        self._usage_repo = usage_repo
        self._notification_service = notification_service
        self._halt_admission_cb = halt_admission_cb
        self._diagnostic_reason_getter = diagnostic_reason_getter

        self._adapter: CodingRuntimeAdapter | None = adapter
        self._capabilities: RuntimeCapabilities | None = None
        self._account: AccountSummary | None = None
        self._locked_account_scope: str | None = None
        self._account_mismatch_active: bool = False
        self._runtime_host_id: str | None = None
        self._connection_id: str | None = None
        self._connection_generation: int = 0
        self._setup_reason: str | None = None
        self._detached_reattached: bool = False
        self._event_task: asyncio.Task[None] | None = None
        self._rate_limit_poll_task: asyncio.Task[None] | None = None
        self._quota_reset_timer_task: asyncio.Task[None] | None = None
        self._observed_poll_task: asyncio.Task[None] | None = None
        self._log_watcher: ObservedLogWatcher | None = None
        self._last_observed_status: ObservedStatusResponse | None = None
        self._latest_rate_limit: RateLimitSnapshot | None = None
        self._rate_limit_fetched_at: datetime | None = None
        self._quota_exhausted: bool = False
        self._quota_reset_at: datetime | None = None
        self._scheduler_wakeup_cb: Callable[[], None] | None = None
        self._alert_service: AlertService | None = None
        self._watchdogs: dict[str, asyncio.Task[None]] = {}
        self._thread_to_task: dict[str, str] = {}
        self._turn_sync_lock = asyncio.Lock()

        self._event_processor = RuntimeEventProcessor(
            db=db,
            runtime_repo=runtime_repo,
            tasks_repo=tasks_repo,
            artifacts=artifacts,
            audit_repo=audit_repo,
            broker=broker,
            usage_service=usage_service,
            approval_service=approval_service,
            git=git,
            cancel_watchdog_cb=self.cancel_watchdog,
            projects_repo=projects_repo,
            lease_service=lease_service,
            budget_service=budget_service,
            worktrees_root=worktrees_root,
            policy_getter=self.effective_policy_for_run_task,
            account_updated_cb=self._on_account_updated,
            halt_admission_cb=halt_admission_cb,
            account_mismatch_getter=lambda: self._account_mismatch_active,
        )
        self._dispatcher = DispatchCoordinator(
            config=config,
            db=db,
            journal=journal,
            projects_repo=projects_repo,
            tasks_repo=tasks_repo,
            runtime_repo=runtime_repo,
            audit_repo=audit_repo,
            broker=broker,
            usage_service=usage_service,
            git=git,
            worktrees_root=worktrees_root,
            turn_sync_lock=self._turn_sync_lock,
            adapter_getter=lambda: self._adapter,
            capabilities_getter=lambda: self._capabilities,
            runtime_host_id_getter=lambda: self._runtime_host_id,
            account_scope_getter=self._account_scope,
            policy_getter=self._effective_policy_for_task,
            start_watchdog_cb=self._start_watchdog,
            register_thread_task_cb=self._register_thread_task,
            lease_service=lease_service,
            budget_service=budget_service,
            on_rpc_error_cb=self.handle_rpc_error,
        )
        self._turn_controls = TurnControlService(
            db=db,
            tasks_repo=tasks_repo,
            runtime_repo=runtime_repo,
            artifacts=artifacts,
            audit_repo=audit_repo,
            broker=broker,
            usage_service=usage_service,
            git=git,
            turn_sync_lock=self._turn_sync_lock,
            adapter_getter=lambda: self._adapter,
            start_watchdog_cb=self._start_watchdog,
            cancel_watchdog_cb=self.cancel_watchdog,
            policy_getter=self.effective_policy_for_task,
            register_thread_task_cb=self._register_thread_task,
            lease_service=lease_service,
            budget_service=budget_service,
            runtime_identity_getter=lambda: self.runtime_identity,
            on_rpc_error_cb=self.handle_rpc_error,
        )
        self._task_lifecycle = TaskLifecycleService(
            db=db,
            projects_repo=projects_repo,
            tasks_repo=tasks_repo,
            runtime_repo=runtime_repo,
            approvals_repo=approvals_repo,
            settings_repo=settings_repo,
            audit_repo=audit_repo,
            broker=broker,
            git=git,
            dispatcher=self._dispatcher,
            turn_controls=self._turn_controls,
            auth_required_getter=lambda: self._adapter is None or self._setup_reason is not None,
            admission_halted_getter=admission_halted_getter,
            setup_reason_getter=lambda: self._setup_reason,
            lease_service=lease_service,
            budget_service=budget_service,
            quota_exhausted_getter=lambda: self._quota_exhausted,
        )

    def bind_p2_services(
        self,
        *,
        lease_service: LeaseService,
        budget_service: BudgetService,
        gate_service: GateService,
        reviewer_event_cb: Callable[[RuntimeEvent], bool],
        scheduler_wakeup_cb: Callable[[], None],
    ) -> None:
        """Bind Phase 2 services into dispatcher, event processor, and task lifecycle."""
        self._dispatcher.bind_p2_services(
            lease_service=lease_service,
            budget_service=budget_service,
        )
        self._turn_controls.bind_p2_services(
            lease_service=lease_service,
            budget_service=budget_service,
        )
        self._event_processor.set_p2_hooks(
            projects_repo=self._projects_repo,
            lease_service=lease_service,
            budget_service=budget_service,
            gate_service=gate_service,
            worktrees_root=self._worktrees_root,
            reviewer_event_cb=reviewer_event_cb,
            scheduler_wakeup_cb=scheduler_wakeup_cb,
            policy_getter=self.effective_policy_for_run_task,
        )
        self._task_lifecycle.set_scheduler_wakeup_cb(scheduler_wakeup_cb)
        self._scheduler_wakeup_cb = scheduler_wakeup_cb

    def bind_p4_services(
        self,
        *,
        external_repo: ExternalSessionRepository,
        usage_repo: UsageRepository,
        alert_service: AlertService,
        supervisor_event_cb: Callable[[RuntimeEvent], bool],
        notification_service: NotificationService | None = None,
    ) -> None:
        """Bind Phase 4 alert, supervisor, external-session, and notification services."""
        self._external_repo = external_repo
        self._usage_repo = usage_repo
        self._alert_service = alert_service
        if notification_service is not None:
            self._notification_service = notification_service
        self._event_processor.set_p4_hooks(
            supervisor_event_cb=supervisor_event_cb,
            external_repo=external_repo,
            usage_repo=usage_repo,
            alert_service=alert_service,
            runtime_host_id_getter=lambda: self._runtime_host_id,
            provenance_getter=self.provenance_label,
        )

    def bind_p3_services(
        self,
        *,
        workflows_repo: WorkflowRepository,
        snapshots_repo: SnapshotRepository,
        handoffs_repo: HandoffRepository,
        planner_event_cb: Callable[[RuntimeEvent], bool],
        handoff_cb: Callable[[str, str, str], Awaitable[object]],
        invalidate_downstream_cb: Callable[
            [str, Sequence[str], Sequence[str], str, str | None], Awaitable[object]
        ],
        extract_messages_cb: Callable[
            [TaskRecord, AttemptRecord, AgentResultContract], Awaitable[object]
        ],
    ) -> None:
        """Bind Phase 3 planner, snapshot, handoff, invalidation, and message hooks."""
        self._dispatcher.bind_p3_services(
            workflows_repo=workflows_repo,
            snapshots_repo=snapshots_repo,
            handoffs_repo=handoffs_repo,
        )
        self._event_processor.set_p3_hooks(
            planner_event_cb=planner_event_cb,
            snapshots_repo=snapshots_repo,
            extract_messages_cb=extract_messages_cb,
            invalidate_downstream_cb=invalidate_downstream_cb,
        )
        self._task_lifecycle.bind_p3_services(
            workflows_repo=workflows_repo,
            snapshots_repo=snapshots_repo,
            handoff_cb=handoff_cb,
            invalidate_downstream_cb=invalidate_downstream_cb,
        )

    @property
    def dispatcher(self) -> DispatchCoordinator:
        """Return the DispatchCoordinator instance used by scheduler ticks."""
        return self._dispatcher

    @property
    def turn_controls(self) -> TurnControlService:
        """Return the TurnControlService instance for handoff and message delivery."""
        return self._turn_controls

    @property
    def runtime_host_id(self) -> str | None:
        """Return the active runtime host ID, if connected."""
        return self._runtime_host_id

    @property
    def task_lifecycle(self) -> TaskLifecycleService:
        """Return the TaskLifecycleService instance for run/task view serialization."""
        return self._task_lifecycle

    @property
    def turn_sync_lock(self) -> asyncio.Lock:
        """Return shared turn synchronization lock for runtime consumers and reviewers."""
        return self._turn_sync_lock

    @property
    def is_connected(self) -> bool:
        """Return True when runtime adapter is connected with an active host connection."""
        return self._adapter is not None and self._connection_id is not None

    @property
    def is_account_ready(self) -> bool:
        """Return True when runtime authentication is established and setup is not blocked."""
        return self._adapter is not None and self._setup_reason is None

    @property
    def capabilities(self) -> RuntimeCapabilities | None:
        """Return the current RuntimeCapabilities snapshot, if connected."""
        return self._capabilities

    @property
    def setup_reason(self) -> str | None:
        """Return current setup blocker reason, if runtime setup is incomplete."""
        return self._setup_reason

    @property
    def adapter(self) -> CodingRuntimeAdapter | None:
        """Return the configured CodingRuntimeAdapter instance."""
        return self._adapter

    @property
    def connection_generation(self) -> int:
        """Return the active runtime connection generation."""
        return self._connection_generation

    @property
    def current_connection_id(self) -> str | None:
        """Return the active SQLite connection row ID, if connected."""
        return self._connection_id

    @property
    def account_scope(self) -> str:
        """Return the current non-secret account scope string."""
        return self._account_scope()

    @property
    def host_mode(self) -> RuntimeHostMode:
        """Return the active runtime host mode from adapter or configuration."""
        if self._adapter is not None:
            mode_attr: object = getattr(self._adapter, "host_mode", None)
            if isinstance(mode_attr, RuntimeHostMode):
                return mode_attr
        if self._capabilities is not None:
            return self._capabilities.host_mode
        return self._config.runtime.host_mode

    @property
    def runtime_identity(self) -> str:
        """Return stable runtime identity string for the active adapter/mode."""
        if self._adapter is not None:
            ident: object = getattr(self._adapter, "runtime_identity", None)
            if isinstance(ident, str) and ident:
                return ident
        return (
            "codex-detached-socket"
            if self.host_mode is RuntimeHostMode.DETACHED_SOCKET
            else "codex-stdio"
        )

    def provenance_label(self) -> str:
        """Return normalized event provenance label matching active runtime host mode."""
        return (
            "codex_detached_socket"
            if self.host_mode is RuntimeHostMode.DETACHED_SOCKET
            else "codex_stdio"
        )

    def restart_warning_text(self) -> str:
        """Return mode-appropriate restart warning copy."""
        if self.host_mode is RuntimeHostMode.DETACHED_SOCKET:
            return DETACHED_RESTART_WARNING_TEXT
        return RESTART_WARNING_TEXT

    @property
    def detached_reattached(self) -> bool:
        """Return True if the active runtime connection re-attached to a surviving host."""
        return self._detached_reattached

    @property
    def latest_rate_limit(self) -> RateLimitSnapshot | None:
        """Return the most recently observed rate-limit snapshot."""
        return self._latest_rate_limit

    @property
    def is_quota_exhausted(self) -> bool:
        """Return True when Codex quota/rate limits currently block ordinary usage."""
        return self._quota_exhausted

    @property
    def quota_reset_at(self) -> datetime | None:
        """Return the UTC reset timestamp for an active quota block, if known."""
        return self._quota_reset_at

    @property
    def quota_five_hour_used_percent(self) -> float | None:
        """Return cached primary 5-hour quota utilization percent if known."""
        if self._latest_rate_limit is None or self._latest_rate_limit.primary is None:
            return None
        return float(self._latest_rate_limit.primary.used_percent)

    def isolated_no_native_adapter_available(self) -> bool:
        """Return True when non-native write tasks are safely isolated from agents.enabled=true."""
        if not self._config.multi_agent.native_delegation_default:
            return True
        return self._adapter is not None and not isinstance(self._adapter, BaseJsonRpcCodexAdapter)

    def active_native_children(self) -> tuple[ActiveAttemptInfo, ...]:
        """Return currently active native subagent slots for scheduler accounting."""
        return self._event_processor.active_native_children()

    def register_thread_task(self, thread_id: str, task_id: str) -> None:
        """Publicly register an internal thread_id to task_id mapping after recovery."""
        self._register_thread_task(thread_id, task_id)

    def start_watchdog(self, attempt_id: str, wall_time_seconds: int) -> None:
        """Publicly arm or reset an attempt wall-time watchdog."""
        self._start_watchdog(attempt_id, wall_time_seconds)

    def _account_scope(self) -> str:
        """Return current non-secret account scope string."""
        if self._account is not None and self._account.account_scope:
            return self._account.account_scope
        if self._locked_account_scope is not None:
            return self._locked_account_scope
        return "acct_unauthenticated"

    async def _find_active_db_account_scopes(self) -> tuple[str, ...]:
        """Collect account_scopes referenced by active bindings, runs, attempts, or hosts."""
        queries = (
            """
            SELECT DISTINCT t.account_scope
              FROM thread_bindings tb
              JOIN threads t ON t.id = tb.thread_id
             WHERE tb.released_at_ms IS NULL
            """,
            """
            SELECT DISTINCT t.account_scope
              FROM attempts a
              JOIN turns tr ON tr.attempt_id = a.id
              JOIN threads t ON t.id = tr.thread_id
             WHERE a.state IN ('CREATED', 'DISPATCHING', 'ACTIVE', 'STOP_REQUESTED', 'RECONCILING')
            """,
            """
            SELECT DISTINCT th.account_scope
              FROM workflow_runs r
              JOIN tasks tk ON tk.run_id = r.id
              JOIN attempts a ON a.task_id = tk.id
              JOIN turns tr ON tr.attempt_id = a.id
              JOIN threads th ON th.id = tr.thread_id
             WHERE r.status NOT IN ('COMPLETED', 'CANCELLED', 'FAILED')
            """,
            """
            SELECT DISTINCT account_scope
              FROM runtime_hosts
             WHERE mode = 'detached-socket'
               AND stopped_at_ms IS NULL
               AND health <> 'STOPPED'
            """,
        )
        scopes: set[str] = set()
        for sql in queries:
            for row in await self._db.fetch_all(sql):
                raw = row[0]
                if isinstance(raw, str) and raw and raw != "acct_unauthenticated":
                    scopes.add(raw)
        return tuple(sorted(scopes))

    async def _handle_account_scope_mismatch(
        self,
        *,
        expected_scope: str,
        actual_scope: str,
        source: str,
        generation: int,
    ) -> None:
        """Fail closed on mid-run account_scope switch: halt admission and emit mismatch."""
        reason = (
            f"Account scope mismatch ({expected_scope} -> {actual_scope}); "
            "admission halted fail-closed"
        )
        self._account_mismatch_active = True
        self._setup_reason = reason
        self._account = None
        self._capabilities = None
        self._detached_reattached = False
        if self._halt_admission_cb is not None:
            self._halt_admission_cb(reason)
        _LOG.error(
            "runtime.account.mismatch",
            expected=expected_scope,
            actual=actual_scope,
            source=source,
        )
        with contextlib.suppress(DiacheirisiError):
            async with self._db.write_tx() as tx:
                if self._runtime_host_id is not None:
                    with contextlib.suppress(DiacheirisiError):
                        await self._runtime_repo.update_runtime_host_health(
                            tx, self._runtime_host_id, health="DEGRADED"
                        )
                if self._connection_id is not None:
                    await self._runtime_repo.close_connection(
                        tx, self._connection_id, reason="account_scope_mismatch"
                    )
                    self._connection_id = None
                await self._audit_repo.append(
                    tx,
                    actor="system:runtime",
                    action="runtime.account.mismatch",
                    target="runtime",
                    reason=reason,
                )
                env = await self._broker.emit_in_tx(
                    tx,
                    event_type="runtime.account.mismatch",
                    source="orchestrator.runtime",
                    scope=EventScope(connection_generation=max(1, generation)),
                    payload={
                        "expectedAccountScope": expected_scope,
                        "actualAccountScope": actual_scope,
                        "source": source,
                    },
                    severity=Severity.CRITICAL,
                )
            if env is not None:
                self._broker.publish_envelope(env)

    async def _on_account_updated(self, event: RuntimeEvent) -> None:
        """Inspect account/updated notifications and halt fail-closed on scope switch."""
        raw_params = event.payload.get("params")
        params = (
            {str(k): v for k, v in cast("dict[object, object]", raw_params).items()}
            if isinstance(raw_params, dict)
            else {}
        )
        new_scope: str | None = None
        raw_scope = params.get("accountScope") or params.get("account_scope")
        if isinstance(raw_scope, str) and raw_scope:
            new_scope = raw_scope
        elif "workspaceRouting" in params or "userId" in params:
            new_scope = derive_account_scope(params)
        elif self._adapter is not None:
            with contextlib.suppress(DiacheirisiError, ConnectionError):
                acct = await self._adapter.account_info()
                if not acct.authenticated and acct.requires_openai_auth:
                    new_scope = "acct_unauthenticated"
                else:
                    new_scope = acct.account_scope

        expected_scope = self._locked_account_scope or (
            self._account.account_scope if self._account is not None else None
        )
        if expected_scope is None:
            db_scopes = await self._find_active_db_account_scopes()
            if db_scopes:
                expected_scope = db_scopes[0]

        if (
            expected_scope is not None
            and expected_scope != "acct_unauthenticated"
            and new_scope is not None
            and new_scope != expected_scope
        ):
            await self._handle_account_scope_mismatch(
                expected_scope=expected_scope,
                actual_scope=new_scope,
                source="account/updated",
                generation=event.connection_generation,
            )
            for task in list(self._watchdogs.values()):
                if not task.done():
                    task.cancel()
            self._watchdogs.clear()
            if self._adapter is not None:
                with contextlib.suppress(DiacheirisiError, ConnectionError):
                    await self._adapter.disconnect()
                self._adapter = None

    def update_config(self, config: DiacheirisiConfig) -> None:
        """Apply hot-reloaded configuration updates including ObservedLogWatcher toggle."""
        prev_observed = self._config.runtime.allow_observed_sessions
        self._config = config
        self._dispatcher.update_config(config)
        if self._capabilities is not None:
            rebuilt = build_runtime_capabilities(
                runtime_version=self._capabilities.runtime_version,
                schema_fingerprint=self._capabilities.schema_fingerprint,
                host_mode=self.host_mode,
                available_methods=set(self._capabilities.entries.keys()),
                allow_observed_sessions=config.runtime.allow_observed_sessions,
                os_notifications_enabled=config.monitoring.os_notifications_enabled,
                os_notifier_available=(
                    self._notification_service.is_notifier_available()
                    if self._notification_service is not None
                    else None
                ),
            )
            self._capabilities = rebuilt
        if not prev_observed and config.runtime.allow_observed_sessions:
            self._start_observed_loop()
        elif prev_observed and not config.runtime.allow_observed_sessions:
            self._stop_observed_loop()

    async def connect_runtime(self) -> RuntimeStatusResponse:
        """Connect adapter, record/reuse host and connection, and start background loops."""
        external_adapter_injected = self._adapter is not None
        matched_host_id: str | None = None
        reattached = False
        try:
            adapter, matched_host_id, reattached = await prepare_runtime_adapter(
                config=self._config,
                data_dir=self._data_dir,
                db=self._db,
                runtime_repo=self._runtime_repo,
                audit_repo=self._audit_repo,
                existing_adapter=self._adapter,
            )
            self._adapter = adapter
            try:
                caps = await self._adapter.connect()
            except StateConflictError:
                if not reattached or external_adapter_injected or matched_host_id is None:
                    raise
                # Attach verification failed during handshake -> retire old host and spawn fresh.
                async with self._db.write_tx() as tx:
                    await self._runtime_repo.mark_runtime_host_stopped(tx, matched_host_id)
                self._adapter = None
                adapter, matched_host_id, reattached = await prepare_runtime_adapter(
                    config=self._config,
                    data_dir=self._data_dir,
                    db=self._db,
                    runtime_repo=self._runtime_repo,
                    audit_repo=self._audit_repo,
                    existing_adapter=None,
                )
                self._adapter = adapter
                caps = await self._adapter.connect()
            account = await self._adapter.account_info()
            health = await self._adapter.health()
        except SetupRequiredError as exc:
            self._setup_reason = exc.message
            self._capabilities = None
            self._account = None
            self._detached_reattached = False
            _LOG.warning("runtime.setup_required", reason=exc.message)
            return await self.runtime_status()
        except DiacheirisiError as exc:
            self._setup_reason = exc.message
            self._detached_reattached = False
            _LOG.warning("runtime.connect_degraded", reason=exc.message)
            return await self.runtime_status()

        new_scope = (
            account.account_scope if (account.authenticated and account.account_scope) else None
        )
        expected_scope: str | None = None
        if new_scope is not None:
            if self._locked_account_scope is not None and self._locked_account_scope != new_scope:
                expected_scope = self._locked_account_scope
            else:
                active_scopes = await self._find_active_db_account_scopes()
                for active_scope in active_scopes:
                    if active_scope != new_scope:
                        expected_scope = active_scope
                        break
        if expected_scope is not None and new_scope is not None:
            await self._handle_account_scope_mismatch(
                expected_scope=expected_scope,
                actual_scope=new_scope,
                source="connect_runtime",
                generation=health.connection_generation,
            )
            with contextlib.suppress(DiacheirisiError, ConnectionError):
                await self._adapter.disconnect()
            self._adapter = None
            return await self.runtime_status()

        if new_scope is not None:
            self._locked_account_scope = new_scope
            self._account_mismatch_active = False

        self._capabilities = caps
        self._account = account
        self._connection_generation = health.connection_generation
        self._detached_reattached = reattached
        schema_entry = caps.entries.get("protocol.schemaMatch")
        if schema_entry is not None and schema_entry.state is not CapabilityState.SUPPORTED:
            self._setup_reason = schema_entry.reason
        else:
            self._setup_reason = None

        marker = (
            self._adapter.host_marker if isinstance(self._adapter, SocketCodexAdapter) else None
        )
        host_mode = health.host_mode
        async with self._db.write_tx() as tx:
            if matched_host_id is not None:
                await self._runtime_repo.update_runtime_host_health(
                    tx,
                    matched_host_id,
                    health="HEALTHY" if self._setup_reason is None else "DEGRADED",
                )
                resolved_host_id = matched_host_id
            else:
                host_rec = await self._runtime_repo.create_runtime_host(
                    tx,
                    mode=host_mode,
                    binary_version=caps.runtime_version,
                    protocol_fingerprint=caps.schema_fingerprint,
                    pid=marker.pid if marker is not None else os.getpid(),
                    socket_path=marker.socket_path if marker is not None else None,
                    ownership_nonce=(
                        marker.ownership_nonce if marker is not None else secrets.token_hex(12)
                    ),
                    account_scope=self._account_scope(),
                    health="HEALTHY" if self._setup_reason is None else "DEGRADED",
                    process_start_time_ticks=(
                        marker.process_start_time_ticks if marker is not None else None
                    ),
                )
                resolved_host_id = host_rec.id
            conn_rec = await self._runtime_repo.create_connection(
                tx,
                runtime_host_id=resolved_host_id,
                connection_generation=health.connection_generation,
            )
        self._runtime_host_id = resolved_host_id
        self._connection_id = conn_rec.id
        self._broker.set_current_generation(health.connection_generation)
        self._approval_service.bind_connection(
            connection_id=conn_rec.id,
            generation=health.connection_generation,
        )

        if self._event_task is not None and not self._event_task.done():
            self._event_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._event_task
        self._event_task = asyncio.create_task(self._consume_events())

        with contextlib.suppress(DiacheirisiError, ConnectionError):
            await self.refresh_rate_limits(force=True)
        self._start_rate_limit_loop()
        if self._config.runtime.allow_observed_sessions:
            self._start_observed_loop()
        return await self.runtime_status()

    async def reconnect_runtime(self) -> RuntimeStatusResponse:
        """Disconnect and reconnect the Codex runtime adapter."""
        await self.disconnect_runtime(reason="manual_reconnect")
        return await self.connect_runtime()

    async def disconnect_runtime(self, *, reason: str = "shutdown") -> None:
        """Stop event consumer, background pollers, watchdogs, and disconnect adapter."""
        for task in list(self._watchdogs.values()):
            if not task.done():
                task.cancel()
        self._watchdogs.clear()
        for bg_task in (
            self._observed_poll_task,
            self._rate_limit_poll_task,
            self._quota_reset_timer_task,
        ):
            if bg_task is not None and not bg_task.done():
                bg_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await bg_task
        self._observed_poll_task = None
        self._log_watcher = None
        self._rate_limit_poll_task = None
        self._quota_reset_timer_task = None
        await self._event_processor.stop_post_turn_tasks()
        if self._adapter is not None:
            with contextlib.suppress(DiacheirisiError, ConnectionError):
                await self._adapter.disconnect()
        if self._event_task is not None and not self._event_task.done():
            try:
                await asyncio.wait_for(asyncio.shield(self._event_task), timeout=1.0)
            except TimeoutError:
                async with self._turn_sync_lock:
                    if not self._event_task.done():
                        self._event_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await self._event_task
        self._event_task = None
        if self._connection_id is not None:
            with contextlib.suppress(DiacheirisiError):
                async with self._db.write_tx() as tx:
                    await self._runtime_repo.close_connection(
                        tx, self._connection_id, reason=reason
                    )
            self._connection_id = None
        if (
            self._runtime_host_id is not None
            and self.host_mode is RuntimeHostMode.STDIO_CHILD
            and reason == "shutdown"
        ):
            with contextlib.suppress(DiacheirisiError):
                async with self._db.write_tx() as tx:
                    await self._runtime_repo.mark_runtime_host_stopped(tx, self._runtime_host_id)

    async def _consume_events(self) -> None:
        """Background loop streaming events from CodingRuntimeAdapter into EventProcessor."""
        if self._adapter is None:
            return
        try:
            async for event in self._adapter.events():
                try:
                    quota_err = _extract_quota_error_from_event(event)
                    was_exhausted_before = self._quota_exhausted
                    if quota_err is not None:
                        # Latch before process_event so SchedulerService wakeup sees QUOTA.
                        self.mark_quota_exhausted_from_rpc()
                    async with self._turn_sync_lock:
                        await self._event_processor.process_event(
                            event, account_scope=self._account_scope()
                        )
                    if quota_err is not None:
                        await self.handle_rpc_error(
                            RateLimitedError(quota_err),
                            was_exhausted_override=was_exhausted_before,
                        )
                except DiacheirisiError as exc:
                    _LOG.warning(
                        "runtime.event_consumer.event_error",
                        method=event.method,
                        code=exc.code,
                        error=exc.message,
                    )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            _LOG.exception("runtime.event_consumer.crashed", error=str(exc))

    async def health_snapshot(self) -> HealthResponse:
        """Build HealthResponse reflecting emergency stop, runtime health, and setup state."""
        if self._diagnostic_reason_getter is not None:
            diag_reason = self._diagnostic_reason_getter()
            if diag_reason is not None:
                return HealthResponse(
                    status="degraded",
                    version="0.1.0",
                    emergency_stop_active=False,
                    runtime_connected=False,
                    setup_reason=diag_reason,
                )
        estop = await self._settings_repo.get_emergency_stop()
        connected = False
        degraded = False
        if self._adapter is not None:
            h = await self._adapter.health()
            connected = h.healthy
            degraded = h.status == "degraded"
        halted = self._admission_halted_getter()
        if halted is not None or degraded:
            status = "degraded"
            reason = halted or self._setup_reason
        elif not connected:
            status = "setup_required"
            reason = self._setup_reason or "Codex runtime not connected"
        else:
            status = "ok"
            reason = None
        return HealthResponse(
            status=status,
            version="0.1.0",
            emergency_stop_active=estop.active,
            runtime_connected=connected,
            setup_reason=reason,
        )

    async def refresh_rate_limits(self, *, force: bool = False) -> RateLimitSnapshot | None:
        """Refresh rate-limit snapshot, track QUOTA exhaustion, and arm reset wakeup (§24.6)."""
        if self._adapter is None:
            return self._latest_rate_limit
        now = datetime.now(UTC)
        if (
            not force
            and self._rate_limit_fetched_at is not None
            and (now - self._rate_limit_fetched_at).total_seconds() < _RATE_LIMIT_POLL_SECONDS
        ):
            return self._latest_rate_limit

        rate = await self._adapter.read_rate_limits()
        self._latest_rate_limit = rate
        self._rate_limit_fetched_at = now
        if rate is None:
            return None

        primary_full = rate.primary is not None and rate.primary.used_percent >= 100
        secondary_full = rate.secondary is not None and rate.secondary.used_percent >= 100
        exhausted = (not rate.ordinary_usage_allowed) or primary_full or secondary_full

        reset_dt: datetime | None = None
        if exhausted:
            win = (
                rate.secondary
                if secondary_full and not primary_full
                else (rate.primary or rate.secondary)
            )
            if win is not None and win.resets_at > 0:
                ts_sec = win.resets_at if win.resets_at < 10_000_000_000 else win.resets_at / 1000.0
                reset_dt = datetime.fromtimestamp(ts_sec, tz=UTC)

        was_exhausted = self._quota_exhausted
        self._quota_exhausted = exhausted
        self._quota_reset_at = reset_dt

        if exhausted and reset_dt is not None:
            self._schedule_quota_reset_wakeup(reset_dt)
        elif not exhausted and self._quota_reset_timer_task is not None:
            if not self._quota_reset_timer_task.done():
                self._quota_reset_timer_task.cancel()
            self._quota_reset_timer_task = None

        if not was_exhausted and exhausted:
            await self._broker.emit(
                event_type="runtime.quota.exhausted",
                source="orchestrator.runtime",
                scope=EventScope(connection_generation=self._connection_generation),
                payload={
                    "quotaResetAt": reset_dt.isoformat() if reset_dt is not None else None,
                    "ordinaryUsageAllowed": rate.ordinary_usage_allowed,
                },
                severity=Severity.WARNING,
            )
        elif was_exhausted and not exhausted:
            estop = await self._settings_repo.get_emergency_stop()
            await self._broker.emit(
                event_type="runtime.quota.cleared",
                source="orchestrator.runtime",
                scope=EventScope(connection_generation=self._connection_generation),
                payload={"ordinaryUsageAllowed": rate.ordinary_usage_allowed},
                severity=Severity.INFO,
            )
            if not estop.active and self._scheduler_wakeup_cb is not None:
                self._scheduler_wakeup_cb()
        return rate

    def mark_quota_exhausted_from_rpc(self, reset_at: datetime | None = None) -> None:
        """Immediately mark quota exhausted on upstream quota/rate-limit RPC error."""
        self._quota_exhausted = True
        if reset_at is not None:
            self._quota_reset_at = reset_at
            self._schedule_quota_reset_wakeup(reset_at)

    @staticmethod
    def is_quota_rpc_error(exc: Exception) -> bool:
        """Return True when an exception indicates upstream Codex quota or 429 throttling."""
        if isinstance(exc, RateLimitedError):
            return True
        if isinstance(exc, DiacheirisiError):
            if exc.http_status == 429 or exc.code == "LOCAL_RATE_LIMIT":
                return True
            if exc.details.get("rpcCode") == 429:
                return True
            for detail_key in ("codexErrorInfo", "errorCode"):
                detail_val = exc.details.get(detail_key)
                if detail_val is not None and _is_quota_text(str(detail_val)):
                    return True
            return _is_quota_text(exc.message)
        return _is_quota_text(str(exc))

    async def handle_rpc_error(
        self,
        exc: Exception,
        *,
        was_exhausted_override: bool | None = None,
    ) -> bool:
        """Immediately latch quota exhaustion on upstream quota/rate-limit RPC errors."""
        if not self.is_quota_rpc_error(exc):
            return False
        was_exhausted = (
            self._quota_exhausted if was_exhausted_override is None else was_exhausted_override
        )
        # Latch immediately before awaiting read_rate_limits() to prevent retry races.
        self.mark_quota_exhausted_from_rpc()
        reset_dt: datetime | None = None
        if self._adapter is not None:
            with contextlib.suppress(DiacheirisiError, ConnectionError):
                rate = await self._adapter.read_rate_limits()
                if rate is not None:
                    self._latest_rate_limit = rate
                    self._rate_limit_fetched_at = datetime.now(UTC)
                    primary_full = rate.primary is not None and rate.primary.used_percent >= 100
                    secondary_full = (
                        rate.secondary is not None and rate.secondary.used_percent >= 100
                    )
                    if not rate.ordinary_usage_allowed or primary_full or secondary_full:
                        win = (
                            rate.secondary
                            if secondary_full and not primary_full
                            else (rate.primary or rate.secondary)
                        )
                        if win is not None and win.resets_at > 0:
                            ts_sec = (
                                win.resets_at
                                if win.resets_at < 10_000_000_000
                                else win.resets_at / 1000.0
                            )
                            reset_dt = datetime.fromtimestamp(ts_sec, tz=UTC)
        self.mark_quota_exhausted_from_rpc(reset_at=reset_dt)
        if not was_exhausted:
            with contextlib.suppress(DiacheirisiError):
                await self._broker.emit(
                    event_type="runtime.quota.exhausted",
                    source="orchestrator.runtime",
                    scope=EventScope(connection_generation=self._connection_generation),
                    payload={
                        "quotaResetAt": (
                            self._quota_reset_at.isoformat()
                            if self._quota_reset_at is not None
                            else None
                        ),
                        "ordinaryUsageAllowed": False,
                    },
                    severity=Severity.WARNING,
                )
        return True

    def _schedule_quota_reset_wakeup(self, reset_at: datetime) -> None:
        """Schedule a one-shot timer to re-poll rate limits once quota_reset_at arrives."""
        if self._quota_reset_timer_task is not None and not self._quota_reset_timer_task.done():
            self._quota_reset_timer_task.cancel()

        async def _wake() -> None:
            """Sleep until quota_reset_at plus small jitter and refresh rate limits."""
            delay = max(0.05, (reset_at - datetime.now(UTC)).total_seconds() + 0.05)
            await asyncio.sleep(min(delay, 3600.0))
            with contextlib.suppress(DiacheirisiError, ConnectionError):
                await self.refresh_rate_limits(force=True)

        self._quota_reset_timer_task = asyncio.create_task(_wake())

    def _start_rate_limit_loop(self) -> None:
        """Start periodic 30s rate-limit polling while runtime is connected."""
        if self._rate_limit_poll_task is not None and not self._rate_limit_poll_task.done():
            return

        async def _loop() -> None:
            """Refresh Codex rate limits every 30 seconds."""
            while True:
                await asyncio.sleep(_RATE_LIMIT_POLL_SECONDS)
                with contextlib.suppress(DiacheirisiError, ConnectionError):
                    await self.refresh_rate_limits(force=True)

        self._rate_limit_poll_task = asyncio.create_task(_loop())

    def _start_observed_loop(self) -> None:
        """Start opt-in read-only ObservedLogWatcher background poll loop."""
        if self._observed_poll_task is not None and not self._observed_poll_task.done():
            return

        async def _loop() -> None:
            """Poll Codex Home JSONL logs read-only on startup and every 10s."""
            while True:
                with contextlib.suppress(DiacheirisiError, OSError):
                    await self.poll_observed_sessions()
                await asyncio.sleep(_OBSERVED_POLL_SECONDS)

        self._observed_poll_task = asyncio.create_task(_loop())

    def _stop_observed_loop(self) -> None:
        """Cancel opt-in ObservedLogWatcher background loop cleanly."""
        if self._observed_poll_task is not None and not self._observed_poll_task.done():
            self._observed_poll_task.cancel()
        self._observed_poll_task = None
        self._log_watcher = None

    async def import_external_threads(
        self, *, cwd: str | None = None, limit: int = 20
    ) -> list[ExternalSessionSummary]:
        """Import read-only IMPORTED session snapshots via thread/list + thread/read."""
        if self._account_mismatch_active:
            raise SetupRequiredError(self._setup_reason or "Account scope mismatch")
        if self._external_repo is None:
            raise StateConflictError("External session repository is not configured")
        return await import_external_threads_impl(
            adapter=self._adapter,
            account_scope=self._account_scope(),
            db=self._db,
            runtime_repo=self._runtime_repo,
            external_repo=self._external_repo,
            broker=self._broker,
            cwd=cwd,
            limit=limit,
        )

    async def poll_observed_sessions(self) -> ObservedStatusResponse:
        """Trigger one read-only ObservedLogWatcher scan and return watcher health status."""
        if not self._config.runtime.allow_observed_sessions:
            return ObservedStatusResponse(
                enabled=False,
                capability_state=CapabilityState.OFF,
                logs_root=str(resolve_observed_logs_root(self._config)),
                parser_status="DISABLED",
            )
        if self._external_repo is None:
            raise StateConflictError("External session repository is not configured")
        if self._log_watcher is None:
            self._log_watcher = await build_log_watcher_from_db(
                config=self._config, external_repo=self._external_repo
            )
        status = await poll_observed_logs_impl(
            watcher=self._log_watcher,
            config=self._config,
            account_scope=self._account_scope(),
            db=self._db,
            external_repo=self._external_repo,
            broker=self._broker,
        )
        self._last_observed_status = status
        return status

    async def runtime_status(self) -> RuntimeStatusResponse:
        """Build RuntimeStatusResponse including capabilityMatrix, quota, and restartWarning."""
        connected = False
        gen = self._connection_generation
        if self._adapter is not None:
            h = await self._adapter.health()
            connected = h.healthy
            gen = h.connection_generation
            if connected:
                with contextlib.suppress(DiacheirisiError, ConnectionError):
                    await self.refresh_rate_limits(force=False)
        rate = self._latest_rate_limit
        quota_used = (
            float(rate.primary.used_percent)
            if rate is not None and rate.primary is not None
            else None
        )
        quota_freshness = (
            max(0, int((datetime.now(UTC) - rate.observed_at).total_seconds()))
            if rate is not None
            else None
        )
        caps = self._capabilities
        return RuntimeStatusResponse(
            host_mode=self.host_mode,
            runtime_version=caps.runtime_version if caps else None,
            schema_fingerprint=caps.schema_fingerprint if caps else None,
            connection_generation=gen,
            connected=connected,
            account_type=self._account.auth_type if self._account else None,
            plan_type=self._account.plan_type if self._account else None,
            account_scope=self._account.account_scope if self._account else None,
            capabilities=caps.entries if caps else {},
            restart_warning=self.restart_warning_text(),
            quota_five_hour_used_percent=quota_used,
            quota_freshness_seconds=quota_freshness,
            quota_reset_at=self._quota_reset_at,
            ordinary_usage_allowed=rate.ordinary_usage_allowed if rate is not None else None,
            runtime_identity=self.runtime_identity,
        )

    def _register_thread_task(self, thread_id: str, task_id: str) -> None:
        """Record active internal thread_id to task_id mapping for policy resolution."""
        self._thread_to_task[thread_id] = task_id

    async def _resolve_task_for_thread(self, thread_id: str) -> TaskRecord | None:
        """Resolve task for thread_id via in-memory map or DB active binding fallback."""
        cached_task_id = self._thread_to_task.get(thread_id)
        if cached_task_id is not None:
            task = await self._tasks_repo.get_task(cached_task_id)
            if task is not None:
                return task
            self._thread_to_task.pop(thread_id, None)

        for candidate in await self._tasks_repo.list_tasks():
            attempt = await self._tasks_repo.get_active_attempt_for_task(candidate.id)
            if attempt is None:
                continue
            binding = await self._runtime_repo.get_active_binding_for_attempt(attempt.id)
            if binding is not None and binding.thread_id == thread_id:
                self._thread_to_task[thread_id] = candidate.id
                return candidate
        return None

    def _global_policy_layer(self) -> PolicyLayer:
        """Construct the global baseline policy layer from active configuration."""
        return _build_global_policy_layer(self._config.policy)

    def _run_policy_layer(self, run: WorkflowRunRecord) -> PolicyLayer:
        """Build a PolicyLayer representing run-level governance and overrides."""
        return _build_run_policy_layer(run)

    def effective_policy_for_run(self, project: Project, run: WorkflowRunRecord) -> EffectivePolicy:
        """Compute strict policy intersection across global, project, and run layers."""
        global_layer = self._global_policy_layer()
        project_layer = PolicyLayer(
            layer_name=f"project:{project.id}",
            approval_profile=project.approval_profile,
            execution_trust=project.execution_trust,
            auto_pause_on_critical_alert=False,
        )
        run_layer = self._run_policy_layer(run)
        return intersect_policy_layers((global_layer, project_layer, run_layer))

    def _task_policy_layer(self, task: TaskRecord) -> PolicyLayer:
        """Build task-level scope PolicyLayer without tightening execution trust."""
        return _build_task_policy_layer(task)

    def effective_policy_for_run_task(
        self, project: Project, run: WorkflowRunRecord, task: TaskRecord
    ) -> EffectivePolicy:
        """Compute strict policy intersection across global, project, run, and task layers."""
        return compute_effective_policy_for_run_task(self._config.policy, project, run, task)

    def effective_policy_for_project_task(
        self,
        project: Project,
        task: TaskRecord | None,
        *,
        run: WorkflowRunRecord | None = None,
    ) -> EffectivePolicy:
        """Compute strict policy intersection across global, project, optional run, and task."""
        if run is not None and task is not None:
            return self.effective_policy_for_run_task(project, run, task)
        if run is not None:
            return self.effective_policy_for_run(project, run)
        if task is not None:
            return self._effective_policy_for_task(project, task)
        global_layer = self._global_policy_layer()
        project_layer = PolicyLayer(
            layer_name=f"project:{project.id}",
            approval_profile=project.approval_profile,
            execution_trust=project.execution_trust,
            auto_pause_on_critical_alert=False,
        )
        return intersect_policy_layers((global_layer, project_layer))

    def _effective_policy_for_task(self, project: Project, task: TaskRecord) -> EffectivePolicy:
        """Compute strict policy intersection across global, project, and task layers."""
        global_layer = self._global_policy_layer()
        project_layer = PolicyLayer(
            layer_name=f"project:{project.id}",
            approval_profile=project.approval_profile,
            execution_trust=project.execution_trust,
            auto_pause_on_critical_alert=False,
        )
        task_layer = self._task_policy_layer(task)
        return intersect_policy_layers((global_layer, project_layer, task_layer))

    async def effective_policy_for_task(self, task: TaskRecord) -> EffectivePolicy:
        """Compute intersected effective policy for task using its project and global layers."""
        project = await self._projects_repo.get_project(task.project_id)
        if project is not None:
            run = await self._projects_repo.get_run(task.run_id)
            if run is not None and run.definition_id is not None:
                return self.effective_policy_for_run_task(project, run, task)
            return self._effective_policy_for_task(project, task)
        task_layer = self._task_policy_layer(task)
        return intersect_policy_layers((self._global_policy_layer(), task_layer))

    async def effective_policy_for_thread(self, thread_id: str) -> EffectivePolicy:
        """Compute intersected policy for thread's task/project or conservative global fallback."""
        task = await self._resolve_task_for_thread(thread_id)
        if task is not None:
            return await self.effective_policy_for_task(task)
        return intersect_policy_layers((self._global_policy_layer(),))

    async def create_manual_task(
        self, project_id: str, req: CreateTaskRequest, *, actor: str
    ) -> TaskResponse:
        """Create a manual task inside a single-task workflow run container (P1)."""
        return await self._task_lifecycle.create_manual_task(project_id, req, actor=actor)

    async def get_task_response(self, task_id: str) -> TaskResponse:
        """Fetch TaskResponse with dynamically derived blocking reasons."""
        return await self._task_lifecycle.get_task_response(task_id)

    async def update_manual_task(
        self, task_id: str, req: UpdateTaskRequest, *, expected_version: int, actor: str
    ) -> TaskResponse:
        """Update an un-dispatched task contract with optimistic version checking."""
        return await self._task_lifecycle.update_manual_task(
            task_id, req, expected_version=expected_version, actor=actor
        )

    async def task_action(
        self,
        task_id: str,
        req: TaskActionRequest,
        *,
        expected_version: int,
        actor: str,
        idempotency_key: str,
    ) -> TaskResponse:
        """Execute a P1 task lifecycle action."""
        return await self._task_lifecycle.task_action(
            task_id,
            req,
            expected_version=expected_version,
            actor=actor,
            idempotency_key=idempotency_key,
        )

    async def get_attempt_response(self, attempt_id: str) -> AttemptResponse:
        """Fetch detailed AttemptResponse by ID."""
        attempt = await self._tasks_repo.get_attempt(attempt_id)
        if attempt is None:
            raise NotFoundError(f"Attempt '{attempt_id}' not found")
        return await build_attempt_response(attempt, self._runtime_repo)

    async def follow_up_attempt(
        self, attempt_id: str, req: FollowUpTurnRequest, *, actor: str
    ) -> AttemptResponse:
        """Delegate follow-up turn creation to TurnControlService."""
        estop = await self._settings_repo.get_emergency_stop()
        attempt = await self._turn_controls.follow_up_attempt(
            attempt_id, req, actor=actor, emergency_stop_active=estop.active
        )
        return await build_attempt_response(attempt, self._runtime_repo)

    async def steer_attempt(
        self, attempt_id: str, req: SteerTurnRequest, *, actor: str
    ) -> AttemptResponse:
        """Delegate active-turn steer to TurnControlService."""
        attempt = await self._turn_controls.steer_attempt(attempt_id, req, actor=actor)
        return await build_attempt_response(attempt, self._runtime_repo)

    async def interrupt_attempt(
        self, attempt_id: str, req: InterruptTurnRequest, *, actor: str
    ) -> AttemptResponse:
        """Delegate active-turn interrupt to TurnControlService."""
        attempt = await self._turn_controls.interrupt_attempt(attempt_id, req, actor=actor)
        return await build_attempt_response(attempt, self._runtime_repo)

    def active_turn_count(self) -> int:
        """Return count of active attempt watchdogs as active managed turn indicator."""
        return len(self._watchdogs)

    async def interrupt_run_active(self, run_id: str, reason: str) -> int:
        """Interrupt active managed turns belonging to tasks in run_id."""
        interrupted = 0
        for task in await self._tasks_repo.list_tasks(run_id=run_id):
            active = await self._tasks_repo.get_active_attempt_for_task(task.id)
            if active is None:
                continue
            try:
                await self._turn_controls.interrupt_attempt(
                    active.id, InterruptTurnRequest(reason=reason), actor="system:control"
                )
                interrupted += 1
            except DiacheirisiError:
                continue
        return interrupted

    async def interrupt_all_active(self, reason: str) -> int:
        """Interrupt every active managed turn (used by Emergency Stop and shutdown)."""
        interrupted = 0
        for task in await self._tasks_repo.list_tasks():
            active = await self._tasks_repo.get_active_attempt_for_task(task.id)
            if active is None:
                continue
            try:
                await self._turn_controls.interrupt_attempt(
                    active.id, InterruptTurnRequest(reason=reason), actor="system:control"
                )
                interrupted += 1
            except DiacheirisiError:
                continue
        return interrupted

    def _start_watchdog(self, attempt_id: str, wall_time_seconds: int) -> None:
        """Start or reset wall-time watchdog enforcing maxWallTimeSeconds."""
        self.cancel_watchdog(attempt_id)

        async def _watch() -> None:
            """Sleep for maxWallTimeSeconds and interrupt the attempt if still active."""
            await asyncio.sleep(wall_time_seconds)
            with contextlib.suppress(DiacheirisiError):
                await self._turn_controls.interrupt_attempt(
                    attempt_id,
                    InterruptTurnRequest(reason="maxWallTimeSeconds exceeded"),
                    actor="system:watchdog",
                )

        self._watchdogs[attempt_id] = asyncio.create_task(_watch())

    def cancel_watchdog(self, attempt_id: str) -> None:
        """Cancel any pending wall-time watchdog for attempt_id."""
        task = self._watchdogs.pop(attempt_id, None)
        if task is not None and not task.done():
            task.cancel()
