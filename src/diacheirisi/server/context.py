"""Application dependency context, session auth dependency, and idempotency lock guard."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path

from fastapi import Request, Response

from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.errors import StorageError
from diacheirisi.server.auth import authenticate_api_request
from diacheirisi.server.middleware import check_idempotency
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
from diacheirisi.server.orchestrator.runtime_service import RuntimeService
from diacheirisi.server.orchestrator.scheduler_service import SchedulerService
from diacheirisi.server.orchestrator.snapshot_service import SnapshotService
from diacheirisi.server.orchestrator.supervisor_service import SupervisorService
from diacheirisi.server.orchestrator.usage_service import UsageService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.backup import DbDiagnosticReport
from diacheirisi.store.database import Database
from diacheirisi.store.journal import CommandJournal, IdempotencyStore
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
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.sessions import SessionRepository
from diacheirisi.store.repos.settings import SettingsRepository
from diacheirisi.store.repos.snapshots import SnapshotRepository
from diacheirisi.store.repos.tasks import TaskRepository
from diacheirisi.store.repos.templates import TemplateRepository
from diacheirisi.store.repos.usage import UsageRepository
from diacheirisi.store.repos.workflows import WorkflowRepository
from diacheirisi.store.retention import RetentionManager


@dataclass
class _KeyLockEntry:
    """Reference-counted asyncio lock for serializing concurrent identical Idempotency-Keys."""

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    waiters: int = 0


def _empty_idempotency_locks() -> dict[tuple[str, str, str], _KeyLockEntry]:
    """Create a typed empty dictionary for per-key idempotency lock entries."""
    return {}


@dataclass
class AppContext:
    """Shared container of wired repositories, adapters, and orchestrator services."""

    config: DiacheirisiConfig
    data_dir: Path
    db: Database
    artifacts: ArtifactStore
    journal: CommandJournal
    idempotency: IdempotencyStore
    audit: AuditRepository
    projects: ProjectRepository
    tasks: TaskRepository
    runtime_repo: RuntimeRepository
    approvals_repo: ApprovalRepository
    usage_repo: UsageRepository
    events_repo: EventRepository
    settings_repo: SettingsRepository
    sessions_repo: SessionRepository
    workflows_repo: WorkflowRepository
    leases_repo: LeaseRepository
    gates_repo: GateRepository
    budgets_repo: BudgetRepository
    integration_repo: IntegrationRepository
    templates_repo: TemplateRepository
    plans_repo: PlanRepository
    snapshots_repo: SnapshotRepository
    messages_repo: MessageRepository
    handoffs_repo: HandoffRepository
    alerts_repo: AlertRepository
    external_repo: ExternalSessionRepository
    git: GitCli
    broker: EventBroker
    usage_service: UsageService
    approval_service: ApprovalService
    runtime_service: RuntimeService
    recovery_service: RecoveryService
    control_service: ControlService
    lease_service: LeaseService
    budget_service: BudgetService
    reviewer_service: ReviewerService
    gate_service: GateService
    scheduler_service: SchedulerService
    run_service: RunService
    integration_service: IntegrationService
    snapshot_service: SnapshotService
    planner_service: PlannerService
    replan_service: ReplanService
    handoff_service: HandoffService
    message_service: MessageBusService
    notification_service: NotificationService
    alert_service: AlertService
    supervisor_service: SupervisorService
    analytics_service: AnalyticsService
    retention_manager: RetentionManager
    diagnostic_readonly: bool = False
    diagnostic_report: DbDiagnosticReport | None = None
    _idempotency_locks: dict[tuple[str, str, str], _KeyLockEntry] = field(
        default_factory=_empty_idempotency_locks
    )

    @asynccontextmanager
    async def lock_idempotency_key(
        self, *, actor: str, route: str, key: str
    ) -> AsyncGenerator[None]:
        """Serialize concurrent mutations sharing the same (actor, route, idempotency_key)."""
        map_key = (actor, route, key)
        entry = self._idempotency_locks.get(map_key)
        if entry is None:
            entry = _KeyLockEntry()
            self._idempotency_locks[map_key] = entry
        entry.waiters += 1
        try:
            async with entry.lock:
                yield
        finally:
            entry.waiters -= 1
            if entry.waiters <= 0 and not entry.lock.locked():
                self._idempotency_locks.pop(map_key, None)


class IdempotentMutationHandle:
    """Handle yielded by `idempotent_mutation` holding key, hash, and optional replay."""

    def __init__(
        self,
        *,
        ctx: AppContext,
        actor: str,
        route: str,
        key: str,
        payload_hash: str,
        replay: Response | None,
    ) -> None:
        """Bind mutation metadata and optional cached replay response."""
        self._ctx = ctx
        self._actor = actor
        self._route = route
        self.key = key
        self.payload_hash = payload_hash
        self.replay = replay

    async def commit_response(self, *, status_code: int, body_json: str) -> Response:
        """Persist idempotent response record and return HTTP Response."""
        async with self._ctx.db.write_tx() as tx:
            await self._ctx.idempotency.save(
                tx,
                actor=self._actor,
                route=self._route,
                key=self.key,
                payload_hash=self.payload_hash,
                response_status=status_code,
                response_json=body_json,
            )
        return Response(content=body_json, status_code=status_code, media_type="application/json")


def get_ctx(request: Request) -> AppContext:
    """Extract the initialized AppContext from FastAPI application state."""
    ctx: object = getattr(request.app.state, "ctx", None)
    if not isinstance(ctx, AppContext):
        raise StorageError("Application context is not initialized")
    return ctx


async def require_actor(request: Request) -> str:
    """Authenticate local session cookie and return actor identity."""
    ctx = get_ctx(request)
    return await authenticate_api_request(request, config=ctx.config, sessions=ctx.sessions_repo)


@asynccontextmanager
async def idempotent_mutation(
    request: Request,
    *,
    actor: str,
    route: str,
) -> AsyncGenerator[IdempotentMutationHandle]:
    """Serialize concurrent identical Idempotency-Keys and detect replays or 409 conflicts."""
    ctx = get_ctx(request)
    key, payload_hash, existing = await check_idempotency(
        request,
        store=ctx.idempotency,
        actor=actor,
        route=route,
    )
    if existing is not None:
        yield IdempotentMutationHandle(
            ctx=ctx,
            actor=actor,
            route=route,
            key=key,
            payload_hash=payload_hash,
            replay=Response(
                content=existing.response_json,
                status_code=existing.response_status,
                media_type="application/json",
            ),
        )
        return

    async with ctx.lock_idempotency_key(actor=actor, route=route, key=key):
        # Re-check after acquiring per-key lock so concurrent identical requests replay cleanly.
        _, _, rechecked = await check_idempotency(
            request,
            store=ctx.idempotency,
            actor=actor,
            route=route,
        )
        replay_resp = (
            Response(
                content=rechecked.response_json,
                status_code=rechecked.response_status,
                media_type="application/json",
            )
            if rechecked is not None
            else None
        )
        yield IdempotentMutationHandle(
            ctx=ctx,
            actor=actor,
            route=route,
            key=key,
            payload_hash=payload_hash,
            replay=replay_resp,
        )
